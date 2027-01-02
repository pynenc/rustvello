//! All port I/O shares a checkout deadline. Never return a timed-out socket to the pool.

use rustvello_core::error::{RustvelloError, RustvelloResult};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::Poll;
use tokio::time::{timeout_at, Instant};
use tokio_postgres::{types::ToSql, Row, Statement};

pub(crate) struct Client {
    pub(crate) inner: Option<deadpool_postgres::Client>,
    pub(crate) deadline: Instant,
    poisoned: AtomicBool,
}

pub(crate) struct Transaction<'a> {
    inner: deadpool_postgres::Transaction<'a>,
    deadline: Instant,
    poisoned: &'a AtomicBool,
}

async fn bounded<T>(
    deadline: Instant,
    poisoned: &AtomicBool,
    future: impl Future<Output = Result<T, tokio_postgres::Error>>,
) -> RustvelloResult<T> {
    match timeout_at(deadline, future).await {
        Ok(Ok(value)) => Ok(value),
        Ok(Err(error)) => {
            poisoned.store(true, Ordering::Relaxed);
            // Server details can contain SQL parameters, credentials or task results.
            Err(match error.code() {
                Some(code) => RustvelloError::state_backend(format!(
                    "Postgres operation failed (SQLSTATE {})",
                    code.code()
                )),
                None => RustvelloError::connection_err(
                    "Postgres operation failed (SQLSTATE connection)",
                ),
            })
        }
        Err(_) => {
            poisoned.store(true, Ordering::Relaxed);
            Err(RustvelloError::timeout_err(
                "Postgres operation deadline exceeded; write outcome may be unknown",
            ))
        }
    }
}

/// One statement of a block sent with [`Client::send_together`].
pub(crate) struct Step<'a> {
    pub(crate) sql: &'a str,
    pub(crate) params: &'a [&'a (dyn ToSql + Sync)],
}

type Reply<'a> = Pin<Box<dyn Future<Output = Result<Vec<Row>, tokio_postgres::Error>> + Send + 'a>>;

/// Poll every future in order until all are done. The driver queues a prepared
/// statement on its first poll, so the server gets the statements in this
/// order and the caller waits once for all the answers.
async fn in_order(mut pending: Vec<Reply<'_>>) -> Result<Vec<Vec<Row>>, tokio_postgres::Error> {
    let mut done: Vec<Option<Result<Vec<Row>, tokio_postgres::Error>>> =
        pending.iter().map(|_| None).collect();
    std::future::poll_fn(|cx| {
        for (future, slot) in pending.iter_mut().zip(done.iter_mut()) {
            if slot.is_none() {
                if let Poll::Ready(reply) = future.as_mut().poll(cx) {
                    *slot = Some(reply);
                }
            }
        }
        if done.iter().all(Option::is_some) {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    })
    .await;
    // The first error is the cause; later ones only say "transaction aborted".
    done.into_iter().flatten().collect()
}

// Statements stay prepared on their connection: a repeated one costs one round
// trip instead of two. SQL text must not contain values, only parameters.
macro_rules! queries {
    () => {
        pub(crate) async fn execute(
            &self,
            sql: &str,
            params: &[&(dyn ToSql + Sync)],
        ) -> RustvelloResult<u64> {
            bounded(self.deadline, self.poison(), async {
                let statement = self.raw().prepare_cached(sql).await?;
                self.raw().execute(&statement, params).await
            })
            .await
        }
        pub(crate) async fn query(
            &self,
            sql: &str,
            params: &[&(dyn ToSql + Sync)],
        ) -> RustvelloResult<Vec<Row>> {
            bounded(self.deadline, self.poison(), async {
                let statement = self.raw().prepare_cached(sql).await?;
                self.raw().query(&statement, params).await
            })
            .await
        }
        pub(crate) async fn query_opt(
            &self,
            sql: &str,
            params: &[&(dyn ToSql + Sync)],
        ) -> RustvelloResult<Option<Row>> {
            bounded(self.deadline, self.poison(), async {
                let statement = self.raw().prepare_cached(sql).await?;
                self.raw().query_opt(&statement, params).await
            })
            .await
        }
        pub(crate) async fn query_one(
            &self,
            sql: &str,
            params: &[&(dyn ToSql + Sync)],
        ) -> RustvelloResult<Row> {
            bounded(self.deadline, self.poison(), async {
                let statement = self.raw().prepare_cached(sql).await?;
                self.raw().query_one(&statement, params).await
            })
            .await
        }
        pub(crate) async fn batch_execute(&self, sql: &str) -> RustvelloResult<()> {
            bounded(self.deadline, self.poison(), self.raw().batch_execute(sql)).await
        }
    };
}

impl Client {
    pub(crate) fn new(inner: deadpool_postgres::Client, deadline: Instant) -> Self {
        Self {
            inner: Some(inner),
            deadline,
            poisoned: AtomicBool::new(false),
        }
    }
    fn raw(&self) -> &deadpool_postgres::Client {
        self.inner.as_ref().expect("owned connection")
    }
    fn poison(&self) -> &AtomicBool {
        &self.poisoned
    }
    queries!();
    pub(crate) async fn apply(&self, settings: &crate::db::SessionSettings) -> RustvelloResult<()> {
        bounded(self.deadline, &self.poisoned, settings.apply(self.raw())).await
    }
    /// Give this checkout `extra` more time (large payload transfers).
    pub(crate) fn extend_deadline(&mut self, extra: std::time::Duration) {
        self.deadline += extra;
    }
    /// Send `steps` in order without waiting between them, then wait once.
    ///
    /// `before` and `after` are parameterless statements (`BEGIN`, `COMMIT`).
    /// A failed step aborts the open transaction, so `COMMIT` in `after` then
    /// rolls back and the first error is returned. The caller owns the
    /// transaction: see [`Self::hold_open_transaction`].
    pub(crate) async fn send_together(
        &self,
        before: Option<&str>,
        steps: &[Step<'_>],
        after: Option<&str>,
    ) -> RustvelloResult<Vec<Vec<Row>>> {
        let client = self.raw();
        bounded(self.deadline, &self.poisoned, async move {
            // Prepared first: only a connection's first use waits here.
            let mut statements: Vec<Statement> = Vec::with_capacity(steps.len());
            for step in steps {
                statements.push(client.prepare_cached(step.sql).await?);
            }
            let mut replies: Vec<Reply<'_>> = Vec::with_capacity(steps.len() + 2);
            let simple = |sql| -> Reply<'_> {
                Box::pin(async move { client.batch_execute(sql).await.map(|()| Vec::new()) })
            };
            if let Some(sql) = before {
                replies.push(simple(sql));
            }
            for (statement, step) in statements.iter().zip(steps) {
                replies.push(Box::pin(client.query(statement, step.params)));
            }
            if let Some(sql) = after {
                replies.push(simple(sql));
            }
            let mut rows = in_order(replies).await?;
            if before.is_some() {
                rows.remove(0);
            }
            rows.truncate(steps.len());
            Ok(rows)
        })
        .await
    }

    /// Until [`Self::transaction_closed`], dropping this checkout closes the
    /// connection, so a cancelled or failed block can never leave its open
    /// transaction to the next user of the pool.
    pub(crate) fn hold_open_transaction(&self) {
        self.poisoned.store(true, Ordering::Relaxed);
    }

    pub(crate) fn transaction_closed(&self) {
        self.poisoned.store(false, Ordering::Relaxed);
    }

    pub(crate) async fn transaction(&mut self) -> RustvelloResult<Transaction<'_>> {
        let inner = bounded(
            self.deadline,
            &self.poisoned,
            self.inner.as_mut().expect("owned connection").transaction(),
        )
        .await?;
        Ok(Transaction {
            inner,
            deadline: self.deadline,
            poisoned: &self.poisoned,
        })
    }
}

impl Drop for Client {
    fn drop(&mut self) {
        if self.poisoned.load(Ordering::Relaxed) {
            if let Some(client) = self.inner.take() {
                drop(deadpool_postgres::Object::take(client));
            }
        }
    }
}

impl Transaction<'_> {
    fn raw(&self) -> &deadpool_postgres::Transaction<'_> {
        &self.inner
    }
    fn poison(&self) -> &AtomicBool {
        self.poisoned
    }
    queries!();
    /// Give this transaction `extra` more time (large payload transfers).
    pub(crate) fn extend_deadline(&mut self, extra: std::time::Duration) {
        self.deadline += extra;
    }
    pub(crate) async fn commit(self) -> RustvelloResult<()> {
        bounded(self.deadline, self.poisoned, self.inner.commit()).await
    }
}
