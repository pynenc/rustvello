# Docker-Based Tests

Backend tests for Redis, MongoDB, PostgreSQL, and RabbitMQ run against real
servers in Docker, which must be running locally.

```bash
make test-fault-postgres
make test-fault-mongo
make test-fault-redis
make test-fault-rabbitmq
make test-docker          # all four
```

A target starts its servers once, names them in the variables below and removes them at the end,
also after a failure. The tests of a target share a server: each uses an app id, prefix or database
of its own, so they run in parallel.

| Variable                           | Server                                                  |
| ---------------------------------- | ------------------------------------------------------- |
| `RUSTVELLO_POSTGRES_DSN`           | PostgreSQL 17, or an isolated database that you name    |
| `RUSTVELLO_MONGODB_URI`            | MongoDB 7, a replica set of one node                    |
| `RUSTVELLO_MONGODB_STANDALONE_URI` | MongoDB 7, standalone                                   |
| `RUSTVELLO_MONGODB3_URI`           | MongoDB 3.6, for `rustvello-mongo3`                     |
| `RUSTVELLO_REDIS_URI`              | Redis 5 for the suites, Redis 7.4 for the process kills |
| `RUSTVELLO_RABBITMQ_URI`           | RabbitMQ 3.8 for the suite, 3.13 for the process kills  |

A PostgreSQL server of your own needs `max_connections=500`: the process kills run many
workers at once.

The suites of Redis and RabbitMQ run on the oldest version that Rustvello supports.

## One Test

Without its variable a test of a suite starts a container for itself with
[testcontainers](https://testcontainers.com/) and removes it afterwards. That is handy for a single
test and slow for a suite:

```bash
cargo test -p rustvello-redis --test suite test_route_and_retrieve -- --ignored
```

The process kills in `crates/rustvello/tests/kills` always need the variables.

## How a Test Starts Its Own Container

```rust
use testcontainers::runners::AsyncRunner;
use testcontainers_modules::redis::Redis;

async fn make_broker() -> (testcontainers::ContainerAsync<Redis>, RedisBroker) {
    // 1. Start a fresh container
    let container = Redis::default().start().await.unwrap();

    // 2. Get the mapped port
    let port = container.get_host_port_ipv4(6379).await.unwrap();
    let uri = format!("redis://127.0.0.1:{port}/");

    // 3. Create the backend
    let broker = RedisBroker::new(RedisPool::new(&uri).unwrap());

    // 4. Return both — the container guard keeps Docker alive
    (container, broker)
}
```

The `ContainerAsync<T>` guard implements `Drop` — when it goes out of scope,
the container is stopped and removed. Each test function binds it as `_c` to
keep it alive for the test's duration:

```rust
#[tokio::test]
#[ignore = "requires Docker"]
async fn suite_broker_route_and_retrieve() {
    let (_c, broker) = make_broker().await;
    test_route_and_retrieve(&broker).await;
}
```

## Backend-Specific Notes

The images are those of a test that starts its own container.

### Redis

- Image: `redis:5.0` (via `testcontainers_modules::redis::Redis`)
- Default port: 6379
- Connection: `RedisPool::new(uri)` with `redis://127.0.0.1:{port}/`

### MongoDB (v3 driver)

- Image: `mongo:7` (via `testcontainers_modules::mongo::Mongo`)
- Default port: 27017
- Connection: `MongoPool::new(uri)` with `mongodb://127.0.0.1:{port}/`

### MongoDB (v2 driver — mongo3)

- Image: `mongo:3.6` (via `testcontainers::GenericImage`)
- Default port: 27017
- Connection: `Mongo3Pool::new(uri)` with `mongodb://127.0.0.1:{port}/`
- Uses optimistic CAS for status transitions (no transaction support)

### PostgreSQL

- Image: `postgres:11-alpine` (via `testcontainers_modules::postgres::Postgres`)
- Default port: 5432
- Connection: `Database::connect(conn_string)` with libpq-style connection string
- Default credentials: `user=postgres password=postgres dbname=postgres`
- Auto-migration: The `Database::connect()` method runs schema migrations on
  first connection
- Every test connects with a unique app id, so it gets its own schema.

### RabbitMQ

- Image: `rabbitmq:3.8.22-management` (via `testcontainers_modules::rabbitmq::RabbitMq`)
- Default port: 5672
- Only `Broker` trait is tested (RabbitMQ is a message queue, not a database)

## Test Isolation

- A test must not see what another one stored: take a new app id, prefix or database in
  each, and never empty the whole server.
- A test that stops, blocks or reconfigures its server starts a container of its own.
- Nothing has to be cleaned up: the servers are removed with their data.
- Tests of a backend in memory are the fastest way to try a change of a shared contract:
  `cargo test -p rustvello-mem`.

## Troubleshooting

### "Cannot connect to the Docker daemon"

Ensure Docker Desktop or `dockerd` is running:

```bash
docker info
```

### Tests hang or time out

Testcontainers waits for the container to be "ready" (port open, health check
passing). If a container image is being pulled for the first time, it may take
longer. Pre-pull images to avoid timeout:

```bash
docker pull redis:5.0
docker pull mongo:7
docker pull mongo:3.6
docker pull postgres:11-alpine
docker pull rabbitmq:3.8.22-management
```

### Port conflicts

Testcontainers maps container ports to random host ports, so port conflicts
should not occur. If they do, check for stale containers:

```bash
docker ps -a | grep testcontainers
docker container prune
```
