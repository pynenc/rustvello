//! How often a submit waits for the server, counted on the wire.
//!
//! A proxy between Rustvello and PostgreSQL counts one wait each time the client
//! sends after the server answered. A submit used to wait 33 times; a new
//! statement awaited on its own, or one prepared again per call, fails here.
//!
//! Needs `RUSTVELLO_POSTGRES_DSN` or Docker, as in `suite.rs`.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
use std::sync::Arc;

use rustvello_core::orchestrator::OrchestratorStatus as _;
use rustvello_core::publication::{PublicationRoute, RuntimePublication, SubmissionPublication};
use rustvello_postgres::prelude::*;
use rustvello_proto::call::{CallDTO, SerializedArguments};
use rustvello_proto::identifiers::{InvocationId, RunnerId, TaskId};
use rustvello_proto::invocation::InvocationDTO;
use testcontainers::runners::AsyncRunner;
use testcontainers_modules::postgres::Postgres;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_postgres::config::Host;

#[derive(Default)]
struct Waits {
    count: AtomicUsize,
    client_spoke_last: AtomicBool,
}

/// Forward one local port to `server`, counting the client's waits.
async fn counting_proxy(server: (String, u16), waits: Arc<Waits>) -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        while let Ok((client, _)) = listener.accept().await {
            let upstream = TcpStream::connect(server.clone()).await.unwrap();
            let (mut from_client, mut to_client) = client.into_split();
            let (mut from_server, mut to_server) = upstream.into_split();
            let (sent, answered) = (Arc::clone(&waits), Arc::clone(&waits));
            tokio::spawn(async move {
                let mut buffer = vec![0; 1 << 16];
                while let Ok(n @ 1..) = from_client.read(&mut buffer).await {
                    if !sent.client_spoke_last.swap(true, SeqCst) {
                        sent.count.fetch_add(1, SeqCst);
                    }
                    if to_server.write_all(&buffer[..n]).await.is_err() {
                        break;
                    }
                }
            });
            tokio::spawn(async move {
                let mut buffer = vec![0; 1 << 16];
                while let Ok(n @ 1..) = from_server.read(&mut buffer).await {
                    answered.client_spoke_last.store(false, SeqCst);
                    if to_client.write_all(&buffer[..n]).await.is_err() {
                        break;
                    }
                }
            });
        }
    });
    port
}

fn submission() -> SubmissionPublication {
    let task = TaskId::new("round_trips", "task");
    let call = CallDTO::new(task.clone(), SerializedArguments::default());
    SubmissionPublication {
        invocation: InvocationDTO::new(InvocationId::new(), task, call.call_id.clone()),
        call,
        runner_id: RunnerId::from_string("producer"),
        runner_context: None,
        workflow_root: false,
        cc_arguments: None,
        rate: None,
        route: PublicationRoute {
            queue: "default".into(),
            priority: 0.0,
        },
    }
}

/// Waits of one block of `size`, once its statements are prepared.
async fn waits_of(publication: &dyn RuntimePublication, waits: &Waits, size: usize) -> usize {
    let block = || (0..size).map(|_| submission()).collect();
    publication.submit_block(block()).await.unwrap();
    waits.count.store(0, SeqCst);
    publication.submit_block(block()).await.unwrap();
    waits.count.load(SeqCst)
}

// One thread: the driver writes only after the block queued all its statements,
// so the count does not depend on timing.
#[tokio::test(flavor = "current_thread")]
#[ignore = "requires Docker"]
async fn a_submit_waits_twice_for_the_server_whatever_its_size() {
    let mut container = None;
    let dsn = if let Ok(dsn) = std::env::var("RUSTVELLO_POSTGRES_DSN") {
        dsn
    } else {
        let started = Postgres::default()
            .with_fsync_enabled()
            .start()
            .await
            .unwrap();
        let port = started.get_host_port_ipv4(5432).await.unwrap();
        container = Some(started);
        format!("host=127.0.0.1 port={port} user=postgres password=postgres dbname=postgres")
    };
    let server: tokio_postgres::Config = dsn.parse().unwrap();
    let Host::Tcp(host) = &server.get_hosts()[0] else {
        panic!("needs a TCP server");
    };
    let waits = Arc::new(Waits::default());
    let port = counting_proxy((host.clone(), server.get_ports()[0]), Arc::clone(&waits)).await;
    let credentials = format!(
        "host=127.0.0.1 port={port} user={} password={} dbname={}",
        server.get_user().unwrap(),
        String::from_utf8_lossy(server.get_password().unwrap_or_default()),
        server.get_dbname().unwrap(),
    );
    let app = |name: &str| format!("{name}_{}", RunnerId::new());
    let single = |db: Database| {
        PostgresOrchestrator::new(Arc::new(db))
            .runtime_publication()
            .unwrap()
    };

    let options = PostgresOptions {
        max_pool_size: 1,
        ..Default::default()
    };
    let own = Database::connect_with_options(&credentials, &app("own"), options)
        .await
        .unwrap();
    let own = single(own);
    assert_eq!(waits_of(&*own, &waits, 1).await, 2, "one submit");
    assert_eq!(waits_of(&*own, &waits, 200).await, 2, "a block of 200");

    // A caller's pool: one more, for the session options of each checkout.
    let manager =
        deadpool_postgres::Manager::new(credentials.parse().unwrap(), tokio_postgres::NoTls);
    let pool = deadpool_postgres::Pool::builder(manager)
        .max_size(1)
        .build()
        .unwrap();
    let shared = single(Database::from_pool(pool, &app("shared")).await.unwrap());
    assert_eq!(waits_of(&*shared, &waits, 1).await, 3, "a shared pool");
    drop(container);
}
