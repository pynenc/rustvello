//! A worker killed inside a transaction, on a server as an operator runs it: it
//! keeps an open transaction for 60 s, and the application's user may only read and
//! write its own databases.

use std::time::{Duration, Instant};

use mongodb::bson::{doc, Bson, Document};
use mongodb::error::Error;
use mongodb::Client;
use rustvello_proto::identifiers::InvocationId;
use testcontainers::core::{ContainerPort, IntoContainerPort};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, GenericImage, ImageExt};

use super::kills::kill_at;
use super::{new_db, replacement, Fixture, Status};

/// Users and a replica set together need a key file, of the server's own user.
const START_SERVER: &str = "echo rustvellorustvello > /tmp/key \
    && chmod 400 /tmp/key && chown mongodb /tmp/key \
    && exec docker-entrypoint.sh mongod --replSet rs --keyFile /tmp/key --bind_ip_all";

/// Try until it works.
async fn until_ok<T>(what: &str, step: impl AsyncFn() -> Result<T, Error>) -> T {
    let started = Instant::now();
    loop {
        match step().await {
            Ok(value) => return value,
            Err(error) => assert!(
                started.elapsed() < Duration::from_secs(60),
                "{what}: {error}"
            ),
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// A server with the default limits, and the address for a user who has nothing
/// but `readWrite` on `databases`.
async fn guarded_server(databases: &[&String]) -> (ContainerAsync<GenericImage>, String) {
    let port: ContainerPort = 27017.tcp();
    let server = GenericImage::new("mongo", "7")
        .with_entrypoint("bash")
        .with_exposed_port(port)
        .with_cmd(["-c", START_SERVER])
        .with_env_var("MONGO_INITDB_ROOT_USERNAME", "root")
        .with_env_var("MONGO_INITDB_ROOT_PASSWORD", "root")
        .start()
        .await
        .unwrap();
    let host = server.get_host().await.unwrap();
    let port = server.get_host_port_ipv4(port).await.unwrap();
    let address = |user: &str| {
        format!(
            "mongodb://{user}:{user}@{host}:{port}/?directConnection=true\
             &authSource=admin&serverSelectionTimeoutMS=1000"
        )
    };
    let admin = Client::with_uri_str(address("root"))
        .await
        .unwrap()
        .database("admin");
    until_ok("start the replica set", async || {
        let members = doc! { "_id": 0, "host": "localhost:27017" };
        let config = doc! { "_id": "rs", "members": [members] };
        let started = admin.run_command(doc! { "replSetInitiate": config }).await;
        match started {
            Err(error) if crate::connection::command_code(&error) == Some(23) => Ok(()), // done
            started => started.map(drop),
        }
    })
    .await;
    // Works as soon as the server is the primary.
    until_ok("create the user", async || {
        let roles: Vec<Document> = databases
            .iter()
            .map(|db| doc! { "role": "readWrite", "db": db.as_str() })
            .collect();
        let user = doc! { "createUser": "worker", "pwd": "worker", "roles": roles };
        admin.run_command(user).await
    })
    .await;
    let limit = admin
        .run_command(doc! { "getParameter": 1, "transactionLifetimeLimitSeconds": 1 })
        .await
        .unwrap();
    let limit = limit.get("transactionLifetimeLimitSeconds");
    assert_eq!(limit.and_then(Bson::as_i32), Some(60));
    (server, address("worker"))
}

/// Whether a write to the status of the run has to wait.
async fn is_blocked(f: &Fixture) -> bool {
    f.collection("orch_status")
        .await
        .find_one_and_update(
            doc! { "_id": f.id.as_str() },
            doc! { "$set": { "probe": true } },
        )
        .max_time(Duration::from_millis(300))
        .await
        .is_err()
}

/// Kill the owner inside the transaction of `role`, then do `next` with the same
/// run as another worker.
async fn next_worker_gets_the_run(
    uri: String,
    db: String,
    role: &str,
    point: &str,
    next: impl AsyncFnOnce(&Fixture),
) {
    let f = Fixture::open(uri, db, InvocationId::new()).await;
    assert!(f.pool.transactions());
    f.prepare(role).await;
    kill_at(&f, role, point).await;
    let killed = Instant::now();
    assert!(is_blocked(&f).await, "{point}: no transaction is open");

    let other = f.another();
    let started = Instant::now();
    other.submit().await;
    other.run_to_the_end("another run").await;
    let took = started.elapsed();
    assert!(took < Duration::from_secs(3), "{point}: waited {took:?}");
    assert!(is_blocked(&f).await, "{point}: freed by something else");

    next(&f).await;
    let took = killed.elapsed();
    assert!(took < Duration::from_secs(10), "{point}: took {took:?}");
    println!("ABANDONED {point} {took:?}");
}

/// Catches a transaction that writes a document other runs need, which would stop
/// them too, and a dead worker's transaction that nobody ends, or that needs more
/// rights than `readWrite` to end: its run would stay blocked for a minute.
///
/// Once for a change, which is a transaction, and once for a claim, which is a
/// single write and waits instead of starting again.
#[tokio::test]
#[ignore = "MongoDB gate: make test-fault-mongo"]
async fn a_dead_workers_transaction_stops_no_other_run_and_ends_within_ten_seconds() {
    let (changed, claimed) = (new_db(), new_db());
    let (_server, uri) = guarded_server(&[&changed, &claimed]).await;
    let change = next_worker_gets_the_run(
        uri.clone(),
        changed,
        "success",
        "complete.before_commit",
        async |f| {
            let recover = f.recovery(Status::RunningRecovery, 0);
            f.change_as(&replacement(), recover).await;
            f.run_to_the_end("recovered").await;
        },
    );
    let claim = next_worker_gets_the_run(uri, claimed, "park", "park.before_commit", async |f| {
        f.publication()
            .claim_not_started(&f.id, &replacement())
            .await
            .unwrap()
            .unwrap();
    });
    tokio::join!(change, claim);
}
