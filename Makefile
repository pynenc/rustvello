# Interpreter used by the Python compatibility metadata helper.
PYTHON_BIN ?= $(CURDIR)/.venv/bin/python
MONITORING_LOAD_LOG ?= rustvello=debug,rustvello_monitoring=debug
MONITOR_DEMO_LOG ?= error
# Cargo profile of the Python extension that is built here: `release` without its slow
# last step. The benchmarks use `release`; published wheels use `dist-release`.
EXT_PROFILE = ext

# One build of the Rust tests, with failpoints, disks in trouble and the trouble demo
# compiled in. Targets that name the same packages and features share it: another set of
# either compiles much of it again. `make test-rust TEST_FEATURES=` is the plain build.
RUST_TESTS = cargo test --workspace --exclude py-rustvello $(TEST_FEATURES)
TEST_FEATURES = --features rustvello/sqlite-fault-injection,rustvello/celler-fault-injection,rustvello-celler/trouble,rustvello-monitoring/store-demo

# The tests that need a server, with one set of features for all of them, so the
# targets share their dependencies. `-p` with the backends comes behind it.
SERVER_TESTS = cargo test --no-fail-fast --features rustvello/sqlite,rustvello/celler,rustvello/rabbitmq,rustvello/mongodb3,rustvello/postgres-fault-injection,rustvello/mongodb-fault-injection,rustvello/redis-fault-injection -p rustvello

# Coverage makes the tests slower: CI passes `COVERAGE=` where nobody reads it.
COVERAGE = --cov --cov-config=pyproject.toml --cov-report=xml
PYTHON_TESTS = uv run python -m pytest py-rustvello/ -n auto --dist worksteal $(COVERAGE)
# Markdown checked by `make links` / `make links-online` (and the CI link job).
LINK_SOURCES = README.md '*.md' py-rustvello/README.md 'crates/*/README.md' 'docs/**/*.md' 'skills/**/*.md' evals/README.md benchmarks/README.md

.PHONY: install
install: ## Install dependencies, build the Python extension, and set up pre-commit hooks
	@echo "🚀 Installing dependencies"
	@uv sync --group dev --no-install-package rustvello
	@echo "🚀 Building and installing py-rustvello in develop mode"
	@uv run maturin develop --profile $(EXT_PROFILE) -m py-rustvello/Cargo.toml
	@echo "🚀 Installing pre-commit hooks"
	@uv run python -m pre_commit install

.PHONY: check
check: ## Run all code quality checks (pre-commit)
	@echo "🚀 Running all checks via pre-commit"
	@uv run python -m pre_commit run --all-files

.PHONY: build
build: clean-build ## Build the Python wheel and sdist
	@echo "🚀 Creating wheel file"
	@uvx maturin build --release -m py-rustvello/Cargo.toml --out dist --sdist

.PHONY: build-rust
build-rust: ## Build all Rust crates (excludes py-rustvello cdylib)
	@echo "🚀 Building Rust workspace"
	@cargo build --workspace --exclude py-rustvello

.PHONY: develop
develop: ## Build and install py-rustvello in develop mode
	@echo "🚀 Building and installing package in develop mode"
	@uv run maturin develop --profile $(EXT_PROFILE) -m py-rustvello/Cargo.toml

.PHONY: test-python
test-python: develop ## Build the extension, then run the Python tests in parallel
	@echo "🚀 Testing Python: Running pytest -n auto"
	@$(PYTHON_TESTS)

.PHONY: test-mixed-versions
test-mixed-versions: ## Run workers of 0.15.0 and of the last release (from PyPI) beside the installed extension
	@echo "🚀 Testing Python: an older worker on the same queue"
	@RUSTVELLO_TEST_MIXED_VERSIONS=1 uv run python -m pytest py-rustvello/tests/test_mixed_versions.py

.PHONY: test-python-services
test-python-services: ## Run Python tasks on MongoDB, RabbitMQ, PostgreSQL and Redis in Docker, against the installed extension
	@echo "🚀 Testing Python: tasks on MongoDB, RabbitMQ, PostgreSQL and Redis"
	@scripts/test_python_services.sh

.PHONY: test-python-only
test-python-only: ## Run Python tests in parallel against the already installed extension; COVERAGE= leaves out the coverage
	@echo "🚀 Testing Python: Running pytest -n auto"
	@$(PYTHON_TESTS)

.PHONY: test-python-docs
test-python-docs: ## Run the Python tests that read a page or an example of the docs (all that a change of text needs)
	@echo "🚀 Testing Python: tests that read the documentation"
	@uv run python -m pytest $$(grep -l '"docs"' py-rustvello/tests/test_*.py)

.PHONY: python-versions
python-versions: ## Print Python versions supported by py-rustvello metadata
	@$(PYTHON_BIN) scripts/python_compatibility.py

.PHONY: test-rust
test-rust: ## Run all Rust tests that need no server, the process kills of SQLite and Celler included
	@echo "🚀 Testing Rust: Running cargo test"
	@$(RUST_TESTS)

# Part of `make test-rust`, from the same build.
.PHONY: test-fault
test-fault: ## Run only the fault tests: process kills on SQLite and Celler, errors at failpoints, crashes at every disk call, disks in trouble
	@echo "🚀 Testing Rust: process kills, and keepers in trouble"
	@$(RUST_TESTS) --test kills --test celler_kill --test keepers --test store_trouble_demo
	@echo "🚀 Testing Rust: failpoints, and crashes at every disk call"
	@$(RUST_TESTS) --lib --test store -- failpoints:: boundaries:: crash::

.PHONY: test-compile-fail
test-compile-fail: ## Check what the compiler says about a wrong task macro (compiles rustvello again, about a minute)
	@cargo test -p rustvello-macros --test compile_fail -- --ignored

.PHONY: test-celler-long
test-celler-long: ## Run the long random tests of the Celler store: disks, keepers, comparison with SQLite, process kills; CELLER_SEED=new plays seeds that nobody played
	@cargo test --profile long --no-fail-fast -p rustvello-celler-log -p rustvello-celler-repl -p rustvello-celler -p rustvello \
		--features rustvello-celler/trouble,rustvello/celler-fault-injection \
		--lib --test store --test keepers --test celler_kill -- --ignored

.PHONY: store-chaos
store-chaos: ## Play random troubles on three Celler keepers and check that nothing is lost; STEPS=1000, SEED=.. to play one again
	@CELLER_STEPS="$(STEPS)" CELLER_SEED="$(SEED)" cargo test --profile long -p rustvello-celler --features trouble --test keepers store_chaos_long -- --ignored --nocapture

.PHONY: store-storm
store-storm: ## Add, kill, stop and freeze Celler workers and keepers in big steps and check that nothing is lost; WORKERS=300, ROUNDS=3, SEED=.. to play one again
	@CELLER_STORM_WORKERS="$(or $(WORKERS),300)" CELLER_STORM_ROUNDS="$(or $(ROUNDS),3)" CELLER_SEED="$(SEED)" cargo test --profile long -p rustvello --features celler-fault-injection --test celler_kill storm_long -- --ignored --nocapture

# For recipes that start servers in Docker: `ready <server> <command>` waits until the command works
# in it. A server that ended says why, so none is started with `--rm`. RabbitMQ is asked as its own
# user: root can write the cookie before the server does, which then cannot read it.
READY = ready() { \
		tries=0; \
		until docker exec $${as:+-u $$as} "$$@" >/dev/null 2>&1; do \
			tries=$$((tries + 1)); \
			test $$tries -lt 60 || { echo "not ready: $$*" >&2; docker logs --tail 20 "$$1" >&2; exit 1; }; \
			sleep 1; \
		done; \
	}

.PHONY: test-fault-postgres
test-fault-postgres: ## Run the PostgreSQL suites and process kills on the isolated database of RUSTVELLO_POSTGRES_DSN, or on a server of its own in Docker
	@$(SERVER_TESTS) -p rustvello-postgres --lib --test suite --test round_trips --test kills --no-run
	@set -e; $(READY); \
	if test -z "$$RUSTVELLO_POSTGRES_DSN"; then \
		postgres=$$(docker run -d -p 127.0.0.1::5432 -e POSTGRES_PASSWORD=postgres postgres:17 -c max_connections=500); \
		trap 'docker rm -fv $$postgres >/dev/null || true' EXIT; trap 'exit 130' INT TERM; \
		ready $$postgres pg_isready -h 127.0.0.1 -U postgres; \
		address=$$(docker port $$postgres 5432); \
		export RUSTVELLO_POSTGRES_DSN="host=127.0.0.1 port=$${address##*:} user=postgres password=postgres dbname=postgres"; \
	fi; \
	echo "🚀 Testing Rust: PostgreSQL compliance, network gates and publication process kills"; \
	$(SERVER_TESTS) -p rustvello-postgres --lib --test suite --test round_trips -- --ignored --test-threads=4; \
	echo "🚀 Testing Rust: PostgreSQL trigger, delayed-retry, saved-step, sleep, signal and rate-limit process kills"; \
	$(SERVER_TESTS) -p rustvello-postgres --test kills -- --ignored --test-threads=4 postgres_

# Servers of `test-fault-mongo`: a replica set of one node and a standalone. Docker
# removes them, with their data, when they stop. The data is not in memory: it
# would fill the 4 GB that Docker often has. A transaction that a killed client leaves open ends after 3 s
# here, not after 60 s; the test that needs the default starts its own server.
MONGO_TEST_RUN = docker run -d -p 127.0.0.1::27017 mongo:7 --wiredTigerCacheSizeGB 0.5 --wiredTigerEngineConfigString "file_manager=(close_idle_time=15,close_scan_interval=5,close_handle_minimum=100)"
MONGO_TESTS = $(SERVER_TESTS) -p rustvello-mongo -p rustvello-mongo3

# MongoDB 3.6 has its data in memory: creating indexes on a disk is slow there. Only
# clients are killed, never the server.
.PHONY: test-fault-mongo
test-fault-mongo: ## Run the MongoDB suites (replica set, standalone and 3.6) and process kills, also with RabbitMQ (needs Docker, starts its own servers)
	@$(MONGO_TESTS) --lib --test suite --test kills --test stores --no-run
	@set -e; $(READY); ids=""; \
	trap 'docker rm -fv $$ids >/dev/null || true' EXIT; trap 'exit 130' INT TERM; \
	replica_set=$$($(MONGO_TEST_RUN) --replSet rs --oplogSize 990 --setParameter transactionLifetimeLimitSeconds=3); ids="$$replica_set"; \
	standalone=$$($(MONGO_TEST_RUN)); ids="$$ids $$standalone"; \
	mongo36=$$(docker run -d -p 127.0.0.1::27017 --tmpfs /data/db mongo:3.6 --wiredTigerCacheSizeGB 0.5 --wiredTigerEngineConfigString "file_manager=(close_idle_time=15,close_scan_interval=5,close_handle_minimum=100)"); ids="$$ids $$mongo36"; \
	rabbitmq=$$(docker run -d -p 127.0.0.1::5672 rabbitmq:3.13.7-alpine); ids="$$ids $$rabbitmq"; \
	ready $$replica_set mongosh --quiet --eval 'try { rs.initiate({_id: "rs", members: [{_id: 0, host: "localhost:27017"}]}) } catch (e) {}; quit(db.hello().isWritablePrimary ? 0 : 1)'; \
	ready $$standalone mongosh --quiet --eval 'db.hello()'; \
	ready $$mongo36 mongo --quiet --eval 'db.isMaster()'; \
	as=rabbitmq ready $$rabbitmq rabbitmq-diagnostics -q check_port_connectivity; \
	export RUSTVELLO_MONGODB_URI="mongodb://$$(docker port $$replica_set 27017)/?directConnection=true"; \
	export RUSTVELLO_MONGODB_STANDALONE_URI="mongodb://$$(docker port $$standalone 27017)/?directConnection=true"; \
	export RUSTVELLO_MONGODB3_URI="mongodb://$$(docker port $$mongo36 27017)/"; \
	export RUSTVELLO_RABBITMQ_URI="amqp://guest:guest@$$(docker port $$rabbitmq 5672)/%2f"; \
	echo "🚀 Testing Rust: MongoDB process kills, races and an abandoned transaction"; \
	$(MONGO_TESTS) --lib -- --ignored --test-threads=4; \
	echo "🚀 Testing Rust: MongoDB compliance on a replica set and on 3.6, then on a standalone server"; \
	$(MONGO_TESTS) --test suite -- --ignored --test-threads=8; \
	RUSTVELLO_MONGODB_URI="$$RUSTVELLO_MONGODB_STANDALONE_URI" \
		$(MONGO_TESTS) --test suite -- --ignored --test-threads=8; \
	echo "🚀 Testing Rust: MongoDB trigger, delayed-retry, saved-step, sleep, signal, concurrency- and rate-limit process kills; no lost run without transactions"; \
	$(MONGO_TESTS) --test kills --test stores -- --ignored --test-threads=4 mongodb_

# The suites run on the oldest server that the documentation names, the kills on a
# newer one.
.PHONY: test-fault-redis
test-fault-redis: ## Run the Redis suites (on Redis 5) and process kills (needs Docker and openssl, starts its own servers)
	@$(SERVER_TESTS) -p rustvello-redis --test suite --test suspension --test kills --no-run
	@set -e; $(READY); ids=""; \
	trap 'docker rm -fv $$ids >/dev/null || true' EXIT; trap 'exit 130' INT TERM; \
	oldest=$$(docker run -d -p 127.0.0.1::6379 redis:5.0); ids="$$oldest"; \
	redis=$$(docker run -d -p 127.0.0.1::6379 redis:7.4.1-alpine); ids="$$ids $$redis"; \
	ready $$oldest redis-cli ping; \
	ready $$redis redis-cli ping; \
	echo "🚀 Testing Rust: Redis suites"; \
	RUSTVELLO_REDIS_URI="redis://$$(docker port $$oldest 6379)/" \
		$(SERVER_TESTS) -p rustvello-redis --test suite --test suspension -- --ignored --test-threads=4; \
	echo "🚀 Testing Rust: Redis delayed-retry, saved-step, sleep, signal and delivery process kills"; \
	RUSTVELLO_REDIS_URI="redis://$$(docker port $$redis 6379)/" \
		$(SERVER_TESTS) -p rustvello-redis --test kills -- --ignored --test-threads=4 redis_

# The oldest server that the documentation names.
RABBITMQ_OLDEST = rabbitmq:3.8.22

.PHONY: test-fault-rabbitmq
test-fault-rabbitmq: ## Run the RabbitMQ suite on RabbitMQ 3.8; its process kills are in test-fault-mongo (needs Docker, starts its own server)
	@$(SERVER_TESTS) -p rustvello-rabbitmq --test suite --no-run
	@set -e; $(READY); \
	rabbitmq=$$(docker run -d -p 127.0.0.1::5672 $(RABBITMQ_OLDEST)); \
	trap 'docker rm -fv $$rabbitmq >/dev/null || true' EXIT; trap 'exit 130' INT TERM; \
	as=rabbitmq ready $$rabbitmq rabbitmq-diagnostics -q check_port_connectivity; \
	echo "🚀 Testing Rust: RabbitMQ suite"; \
	RUSTVELLO_RABBITMQ_URI="amqp://guest:guest@$$(docker port $$rabbitmq 5672)/%2f" \
		$(SERVER_TESTS) -p rustvello-rabbitmq --test suite -- --ignored --test-threads=4

.PHONY: test-docker
test-docker: test-fault-postgres test-fault-mongo test-fault-redis test-fault-rabbitmq ## Run all tests that need a server, one backend after the other (needs Docker)

.PHONY: test
test: test-rust test-python ## Run all tests that need no server (Rust with the fault tests, Python)

.PHONY: readme-examples
readme-examples: develop ## Run the README quick starts (Python against the installed build, Rust via cargo)
	@uv run python scripts/readme_examples.py run

.PHONY: skill-examples
skill-examples: develop ## Fresh-agent check: run the agent skill's examples from a copy of skills/rustvello
	@uv run python scripts/readme_examples.py skill

.PHONY: evals-check
evals-check: develop ## Self-test the cross-model eval harness (mock models, no keys, no network)
	@uv run python evals/run.py api-surface
	@uv run python -m pytest evals/tests -q

.PHONY: migration-example
migration-example: develop ## Run the Celery migration example: the Celery app (in-memory transport), then its Rustvello port
	@cd py-rustvello/examples/celery_migration && uv run --no-sync --with celery==5.6.3 python celery_app.py
	@cd py-rustvello/examples/celery_migration && uv run --no-sync python rustvello_app.py

.PHONY: bench-up
bench-up: ## Start the benchmark's Redis, RabbitMQ, MongoDB and PostgreSQL containers (benchmarks/docker-compose.yml)
	@docker compose -f benchmarks/docker-compose.yml up -d --wait

bench bench-rate-limits: EXT_PROFILE = release

.PHONY: bench
bench: develop ## Run the benchmark against Celery and DBOS; BENCH_ARGS="--systems rustvello-sqlite celery-redis" narrows it
	@uv run --no-sync --with-requirements benchmarks/requirements.txt python benchmarks/run.py $(BENCH_ARGS)

.PHONY: bench-rate-limits
bench-rate-limits: develop ## Starts per second of tasks with a rate limit, about a minute per database (needs Docker, starts its own servers); BENCH_ARGS="--databases sqlite postgres" narrows it
	@uv run --no-sync python benchmarks/rate_limits.py $(BENCH_ARGS)

.PHONY: bench-down
bench-down: ## Stop and remove the benchmark containers and their volumes
	@docker compose -f benchmarks/docker-compose.yml down -v

.PHONY: links
links: ## Check repository-relative links in Markdown (offline, needs lychee)
	@python3 scripts/check_repo_links.py
	@python3 scripts/check_doc_versions.py
	@lychee --config lychee.toml --no-progress --offline $(LINK_SOURCES)

.PHONY: links-online
links-online: ## Check all Markdown links, including external ones (needs lychee)
	@lychee --config lychee.toml --no-progress $(LINK_SOURCES)

.PHONY: test-stress
test-stress: ## Run the contention tests of the runner in memory
	@$(RUST_TESTS) --test it concurrency_stress

.PHONY: test-local-cluster-capture
test-local-cluster-capture: develop ## Verify native Rust/Python retry propagation
	@$(RUST_TESTS) --lib test_retry_on_failure -- --nocapture
	@uv sync --extra telemetry
	@uv run python -m pytest py-rustvello/tests/test_trace_context.py -q

.PHONY: test-soak
test-soak: ## Run the slow contention tests of SQLite
	@$(RUST_TESTS) --test stress -- --include-ignored

.PHONY: monitor-demo
monitor-demo: ## Open the monitor of a small shop that works until Ctrl-C, on port 8765 (or MONITOR_PORT)
	@KEEP_ALIVE=1 RUST_LOG="$(MONITOR_DEMO_LOG)" $(RUST_TESTS) --test monitoring_demo shop_with_live_work -- --exact --nocapture

.PHONY: store-demo
store-demo: ## Open the monitor of a shop whose Celler store gets into trouble again and again, until Ctrl-C, on port 8766 (or MONITOR_PORT); STORE_DEMO_SHOTS=1 waits for Enter after each step
	@KEEP_ALIVE=1 RUST_LOG="$(MONITOR_DEMO_LOG)" $(RUST_TESTS) --test store_trouble_demo a_store_in_trouble -- --exact --nocapture

.PHONY: monitoring-load
monitoring-load: ## Generate a cross-language monitoring dataset and keep the dashboard open
	@KEEP_ALIVE=1 RUST_LOG="$(MONITORING_LOAD_LOG)" $(RUST_TESTS) --features rustvello-monitoring/demo --test monitoring_load monitoring_cross_language_load_fixture -- --ignored --nocapture

.PHONY: monitoring-smoke
monitoring-smoke: ## Smoke-test a live monitoring dashboard; pass URL=http://127.0.0.1:PORT
	@test -n "$(URL)" || (echo "Usage: make monitoring-smoke URL=http://127.0.0.1:PORT" >&2; exit 2)
	@$(PYTHON_BIN) scripts/monitoring_smoke.py "$(URL)"

.PHONY: monitoring-layout
monitoring-layout: ## Look for cut or overlapping text on all pages of a live monitor, in Chrome; pass URL=http://127.0.0.1:PORT
	@test -n "$(URL)" || (echo "Usage: make monitoring-layout URL=http://127.0.0.1:PORT" >&2; exit 2)
	@uv run --script scripts/monitoring_layout.py "$(URL)" $(ARGS)

.PHONY: monitoring-pictures
monitoring-pictures: ## Retake the pictures of docs/monitoring from the monitor of the demo; pass URL=http://127.0.0.1:PORT
	@test -n "$(URL)" || (echo "Usage: make monitoring-pictures URL=http://127.0.0.1:PORT" >&2; exit 2)
	@uv run --script scripts/monitoring_pictures.py "$(URL)"

FUZZ_SECONDS = 30

.PHONY: fuzz
fuzz: ## Run each fuzz target for 30 seconds, or FUZZ_SECONDS (needs nightly Rust and cargo-fuzz)
	@echo "🚀 Running fuzz targets ($(FUZZ_SECONDS)s each)"
	@cargo +nightly fuzz run fuzz_json_trigger -- -max_total_time=$(FUZZ_SECONDS)
	@cargo +nightly fuzz run fuzz_toml_config -- -max_total_time=$(FUZZ_SECONDS)

.PHONY: clean-build
clean-build: ## Clean build artifacts
	@echo "🚀 Removing build artifacts"
	@rm -rf dist build
	@cargo clean

.PHONY: publish-python
publish-python: build ## Publish the Python package to PyPI
	@echo "🚀 Publishing Python package to PyPI"
	@uvx twine upload dist/*

.PHONY: publish-rust
publish-rust: ## Publish Rust crates to crates.io (in dependency order)
	@echo "🚀 Publishing Rust crates to crates.io"
	cargo publish -p rustvello-proto
	sleep 30
	cargo publish -p rustvello-core
	sleep 30
	cargo publish -p rustvello-macros
	cargo publish -p rustvello-mem
	cargo publish -p rustvello-sqlite
	cargo publish -p rustvello-redis
	cargo publish -p rustvello-postgres
	cargo publish -p rustvello-mongo
	cargo publish -p rustvello-rabbitmq
	cargo publish -p rustvello-celler-log
	cargo publish -p rustvello-celler-repl
	cargo publish -p rustvello-celler
	cargo publish -p rustvello-otel
	sleep 30
	cargo publish -p rustvello
	cargo publish -p rustvello-monitoring
	sleep 30
	cargo publish -p rustvello-cli
	cargo publish -p rustvello-test-suite

.PHONY: docs-install
docs-install: ## Install rustvello documentation dependencies (uv docs group)
	@echo "🚀 Installing documentation dependencies"
	@uv sync --inexact --only-group docs

.PHONY: docs-render
docs-render: docs-install ## Render rustvello documentation to docs/_build/html
	@echo "🚀 Building rustvello documentation"
	@rm -rf docs/_build
	@uv run --no-sync python -m sphinx -W --keep-going -b html docs/ docs/_build/html
	@echo "📖 Rustvello docs built — open docs/_build/html/index.html"

.PHONY: docs
docs: docs-render ## Build rustvello documentation

.PHONY: docs-build
docs-build: docs-render ## Build rustvello documentation (compat alias)

.PHONY: docs-serve
docs-serve: docs-render ## Serve rustvello documentation locally
	@echo "🚀 Serving rustvello documentation at http://localhost:8080"
	@uv run --no-sync python -m http.server 8080 --directory docs/_build/html

.PHONY: help
help:
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | \
		awk 'BEGIN {FS = ":.*?## "}; {printf "\033[36m%-20s\033[0m %s\n", $$1, $$2}'

.DEFAULT_GOAL := help
