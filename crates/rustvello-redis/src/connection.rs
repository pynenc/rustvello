use redis::aio::MultiplexedConnection;
use redis::{AsyncConnectionConfig, Client, TlsCertificates};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Mutex;

use rustvello_core::error::{RustvelloError, RustvelloResult};
use rustvello_core::reconnectable::Reconnectable;

static NEXT_DOMAIN: AtomicU64 = AtomicU64::new(1);

/// Which keys hold what. A store with another layout is refused: see [`CHECK_FORMAT`].
const FORMAT: &str = "3";

/// Keys that a store of the first layout, which did not say its number, has as soon
/// as somebody used it.
const KEYS_BEFORE_FORMATS: [&str; 8] = [
    "state:history_ts",
    "state:app_infos",
    "state:wf_types",
    "state:joins_open",
    "broker:sequence",
    "orch:atomic_timeline",
    "trg:cron_ids",
    "trg:run_pending",
];

/// ARGV: prefix, [`FORMAT`], then [`KEYS_BEFORE_FORMATS`]. Returns the layout of the
/// store, empty for the first one. A new store gets the one of this version.
///
/// Refusing an old store is simpler than building its lists again: that would have to
/// go on in slices while workers of both versions change the same runs.
const CHECK_FORMAT: &str = r"
local p, format = ARGV[1], ARGV[2]
local found = redis.call('GET', p .. 'format')
if found then return found end
for n = 3, #ARGV do
    if redis.call('EXISTS', p .. ARGV[n]) == 1 then return '' end
end
redis.call('SET', p .. 'format', format)
return format
";

/// Why a store with the layout `found` cannot be used, and what to do.
fn refuse_format(prefix: &str, found: &str) -> RustvelloError {
    let message = if found.is_empty() {
        format!(
            "Redis has runs under {prefix}* that an older Rustvello wrote, and this version \
             keeps its lists in another way. Let the old workers finish their runs and stop \
             them, then delete the keys {prefix}* or use another app id"
        )
    } else {
        format!(
            "the keys {prefix}* in Redis have layout {found}, and this Rustvello knows only \
             layout {FORMAT}. Use the version that wrote them, or another app id"
        )
    };
    RustvelloError::Configuration { message }
}

/// Bounded Redis runtime policy shared by every Rustvello Redis port.
#[derive(Clone, Debug)]
pub struct RedisOptions {
    /// Maximum time used to establish a connection.
    pub connection_timeout_ms: u64,
    /// Maximum time allowed for one Redis response.
    pub operation_timeout_ms: u64,
    /// Time a dequeued invocation remains reserved before it is redelivered.
    pub delivery_lease_ms: u64,
    /// Maximum queued plus leased invocations in this application namespace,
    /// runs that wait for a rate limit included. It refuses new submissions, never
    /// the retry or the recovery of a run that was accepted.
    pub max_queue_rows: u32,
    /// Maximum size of one record: a submission (call with its inline
    /// arguments), a result or an error. Large values go to the payload store
    /// and count here only as a reference.
    pub max_payload_bytes: u32,
    /// Verify server-side non-eviction and persistence before accepting work.
    pub require_durable_server: bool,
}

impl Default for RedisOptions {
    fn default() -> Self {
        Self {
            connection_timeout_ms: 1_000,
            operation_timeout_ms: 1_000,
            delivery_lease_ms: 5_000,
            max_queue_rows: 100_000,
            max_payload_bytes: 1024 * 1024,
            require_durable_server: false,
        }
    }
}

/// Private trust anchors for a `rediss://` endpoint.
#[derive(Clone, Debug)]
pub struct RedisTlsOptions {
    root_certificate_pem: Vec<u8>,
}

impl RedisTlsOptions {
    /// Trust exactly the supplied private CA while retaining normal hostname checks.
    pub fn private_ca_pem(root_certificate_pem: Vec<u8>) -> RustvelloResult<Self> {
        if root_certificate_pem.is_empty() || root_certificate_pem.len() > 1024 * 1024 {
            return Err(RustvelloError::Configuration {
                message: "Redis TLS CA has invalid bounds".into(),
            });
        }
        Ok(Self {
            root_certificate_pem,
        })
    }
}

/// Shared Redis connection pool.
///
/// Wraps a `MultiplexedConnection` which internally multiplexes
/// multiple concurrent requests over a single TCP connection.
///
/// Data is isolated by `app_id`: every Redis key is prefixed with
/// `rustvello:{app_id}:`, so two pools created with different `app_id`
/// values against the same Redis server will not see each other's data.
#[non_exhaustive]
pub struct RedisPool {
    client: Client,
    conn: Mutex<Option<(MultiplexedConnection, std::time::Instant)>>,
    /// Precomputed key root: `"rustvello:{app_id}:"`.
    prefix: String,
    pub(crate) domain: Arc<str>,
    pub(crate) options: RedisOptions,
}

impl RedisPool {
    /// Create a new pool from a Redis URI (e.g. `redis://127.0.0.1/`).
    ///
    /// The `app_id` is used to namespace every key as `rustvello:{app_id}:…`.
    pub fn new(uri: &str, app_id: &str) -> RustvelloResult<Self> {
        Self::new_with_options(uri, app_id, RedisOptions::default())
    }

    /// Create a bounded plaintext Redis pool.
    pub fn new_with_options(
        uri: &str,
        app_id: &str,
        options: RedisOptions,
    ) -> RustvelloResult<Self> {
        if uri.starts_with("rediss://") {
            return Err(RustvelloError::Configuration {
                message: "rediss:// requires RedisPool::new_tls_with_options".into(),
            });
        }
        let client = Client::open(uri).map_err(|e| RustvelloError::Configuration {
            message: format!("invalid Redis URI: {}", e),
        })?;
        Self::from_client(client, app_id, options)
    }

    /// Create a bounded TLS Redis pool with explicit private trust roots.
    pub fn new_tls_with_options(
        uri: &str,
        app_id: &str,
        options: RedisOptions,
        tls: RedisTlsOptions,
    ) -> RustvelloResult<Self> {
        if !uri.starts_with("rediss://") || uri.contains("#insecure") {
            return Err(RustvelloError::Configuration {
                message: "Redis TLS requires a secure rediss:// URI".into(),
            });
        }
        install_tls_crypto_provider();
        let client = Client::build_with_tls(
            uri,
            TlsCertificates {
                client_tls: None,
                root_cert: Some(tls.root_certificate_pem),
            },
        )
        .map_err(|e| RustvelloError::Configuration {
            message: format!("invalid Redis TLS profile: {e}"),
        })?;
        Self::from_client(client, app_id, options)
    }

    fn from_client(client: Client, app_id: &str, options: RedisOptions) -> RustvelloResult<Self> {
        if app_id.is_empty()
            || app_id.len() > 128
            || options.connection_timeout_ms == 0
            || options.operation_timeout_ms == 0
            || options.delivery_lease_ms == 0
            || options.max_queue_rows == 0
            || options.max_payload_bytes == 0
        {
            return Err(RustvelloError::Configuration {
                message: "invalid bounded Redis runtime options".into(),
            });
        }
        let domain_number = NEXT_DOMAIN.fetch_add(1, Ordering::Relaxed);
        Ok(Self {
            client,
            conn: Mutex::new(None),
            prefix: format!("rustvello:{app_id}:"),
            domain: format!("redis-publication-{domain_number}").into(),
            options,
        })
    }

    /// Key prefix including the trailing colon: `"rustvello:{app_id}:"`.
    pub fn prefix(&self) -> &str {
        &self.prefix
    }

    /// Verify that queued work cannot be evicted and Redis has an active
    /// persistence policy. This check is intentionally opt-in for development
    /// servers, but production task runtimes should require it at startup.
    pub async fn verify_server_policy(&self) -> RustvelloResult<()> {
        let mut conn = self.conn().await?;
        let policy: Vec<String> = redis::cmd("CONFIG")
            .arg("GET")
            .arg("maxmemory-policy")
            .query_async(&mut conn)
            .await
            .map_err(redis_err)?;
        let append_only: Vec<String> = redis::cmd("CONFIG")
            .arg("GET")
            .arg("appendonly")
            .query_async(&mut conn)
            .await
            .map_err(redis_err)?;
        let save: Vec<String> = redis::cmd("CONFIG")
            .arg("GET")
            .arg("save")
            .query_async(&mut conn)
            .await
            .map_err(redis_err)?;
        let noeviction = policy.last().is_some_and(|value| value == "noeviction");
        let persistent = append_only.last().is_some_and(|value| value == "yes")
            || save.last().is_some_and(|value| !value.trim().is_empty());
        if !noeviction || !persistent {
            return Err(RustvelloError::Configuration {
                message: "Redis task runtime requires maxmemory-policy=noeviction and AOF or RDB persistence".into(),
            });
        }
        Ok(())
    }

    /// Get or create a multiplexed connection.
    pub async fn conn(&self) -> RustvelloResult<MultiplexedConnection> {
        let mut guard = self.conn.lock().await;
        if let Some((connection, checked)) = guard.as_mut() {
            if checked.elapsed() < Duration::from_millis(250) {
                return Ok(connection.clone());
            }
            let mut probe = connection.clone();
            if redis::cmd("PING")
                .query_async::<String>(&mut probe)
                .await
                .is_ok()
            {
                *checked = std::time::Instant::now();
                return Ok(connection.clone());
            }
            *guard = None;
        }
        let connection = self.connect().await?;
        *guard = Some((connection.clone(), std::time::Instant::now()));
        Ok(connection)
    }

    /// Open a connection, and refuse a store that this version cannot read.
    async fn connect(&self) -> RustvelloResult<MultiplexedConnection> {
        let config = AsyncConnectionConfig::new()
            .set_connection_timeout(Some(Duration::from_millis(
                self.options.connection_timeout_ms,
            )))
            .set_response_timeout(Some(Duration::from_millis(
                self.options.operation_timeout_ms,
            )));
        let mut connection = self
            .client
            .get_multiplexed_async_connection_with_config(&config)
            .await
            .map_err(|e| RustvelloError::state_backend(format!("Redis connect: {}", e)))?;
        let found: String = redis::Script::new(CHECK_FORMAT)
            .arg(&self.prefix)
            .arg(FORMAT)
            .arg(&KEYS_BEFORE_FORMATS)
            .invoke_async(&mut connection)
            .await
            .map_err(redis_err)?;
        if found != FORMAT {
            return Err(refuse_format(&self.prefix, &found));
        }
        Ok(connection)
    }
}

pub(crate) fn redis_err(e: redis::RedisError) -> RustvelloError {
    RustvelloError::state_backend(format!("Redis: {}", e))
}

#[async_trait::async_trait]
impl Reconnectable for RedisPool {
    async fn health_check(&self) -> bool {
        match self.conn().await {
            Ok(mut c) => redis::cmd("PING")
                .query_async::<String>(&mut c)
                .await
                .is_ok(),
            Err(_) => false,
        }
    }

    async fn reconnect(&self) -> RustvelloResult<()> {
        let mut guard = self.conn.lock().await;
        // Drop old connection
        *guard = None;
        let connection = self.connect().await?;
        *guard = Some((connection, std::time::Instant::now()));
        Ok(())
    }
}

/// Keys that one step of [`delete_all`] asks for.
const PURGE_STEP: usize = 500;

/// Delete every key that begins with `prefix`, in steps. It reads all keys of the
/// server, so only a purge does it; everything else has a list to read.
pub(crate) async fn delete_all(
    conn: &mut MultiplexedConnection,
    prefix: &str,
) -> RustvelloResult<()> {
    let pattern = format!("{}*", escape_glob(prefix));
    let mut cursor: u64 = 0;
    loop {
        let (next, keys): (u64, Vec<String>) = redis::cmd("SCAN")
            .arg(cursor)
            .arg("MATCH")
            .arg(&pattern)
            .arg("COUNT")
            .arg(PURGE_STEP)
            .query_async(conn)
            .await
            .map_err(redis_err)?;
        if !keys.is_empty() {
            redis::cmd("UNLINK")
                .arg(&keys)
                .query_async::<()>(conn)
                .await
                .map_err(redis_err)?;
        }
        if next == 0 {
            return Ok(());
        }
        cursor = next;
    }
}

/// A text as a pattern that fits only itself: an app id may have a `*`.
fn escape_glob(text: &str) -> String {
    let mut escaped = String::with_capacity(text.len());
    for letter in text.chars() {
        if matches!(letter, '*' | '?' | '[' | ']' | '\\') {
            escaped.push('\\');
        }
        escaped.push(letter);
    }
    escaped
}

/// Make aws-lc-rs rustls' process default before the redis crate builds a TLS
/// config. When a build links two rustls crypto backends (for example with
/// lapin or other TLS clients), rustls has no default and
/// `ClientConfig::builder()` panics. Installing is idempotent: when a default
/// is already set, that one is kept.
fn install_tls_crypto_provider() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pool_new_valid_uri() {
        let pool = RedisPool::new("redis://127.0.0.1/", "test");
        assert!(pool.is_ok());
    }

    #[test]
    fn pool_new_invalid_uri() {
        let pool = RedisPool::new("not-a-uri", "test");
        assert!(pool.is_err());
        let err = match pool {
            Err(e) => e,
            Ok(_) => panic!("expected error for invalid URI"),
        };
        assert!(
            matches!(err, RustvelloError::Configuration { .. }),
            "expected Configuration, got {:?}",
            err
        );
    }

    /// The names of an app must not reach the keys of another one in a purge.
    #[test]
    fn a_pattern_fits_only_the_text_itself() {
        assert_eq!(escape_glob("rustvello:shop:orch:"), "rustvello:shop:orch:");
        assert_eq!(escape_glob(r"a*b?[c]\"), r"a\*b\?\[c\]\\");
    }

    #[test]
    fn an_old_store_is_refused_with_what_to_do() {
        for (found, wanted) in [("", "older Rustvello"), ("2", "layout 2")] {
            let text = refuse_format("rustvello:shop:", found).to_string();
            assert!(text.contains(wanted), "{text}");
            assert!(text.contains("rustvello:shop:*"), "{text}");
            assert!(text.contains("another app id"), "{text}");
        }
    }

    #[test]
    fn redis_err_maps_to_storage() {
        let redis_error = redis::RedisError::from(std::io::Error::other("test IO error"));
        let mapped = redis_err(redis_error);
        assert!(
            matches!(mapped, RustvelloError::Infrastructure { .. }),
            "expected Infrastructure, got {:?}",
            mapped
        );
    }
}
