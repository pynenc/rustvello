# Interpreter used by the Python compatibility metadata helper.
PYTHON_BIN ?= $(CURDIR)/.venv/bin/python
MONITORING_LOAD_LOG ?= rustvello=debug,rustvello_monitoring=debug
MONITOR_DEMO_LOG ?= error
# Markdown checked by `make links` / `make links-online` (and the CI link job).
LINK_SOURCES = README.md '*.md' py-rustvello/README.md 'crates/*/README.md' 'docs/**/*.md' 'skills/**/*.md' evals/README.md benchmarks/README.md

.PHONY: install
install: ## Install dependencies, build the Python extension, and set up pre-commit hooks
	@echo "🚀 Installing dependencies"
	@uv sync --group dev --no-install-package rustvello
	@echo "🚀 Building and installing py-rustvello in develop mode"
	@uv run maturin develop --release -m py-rustvello/Cargo.toml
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
	@uv run maturin develop --release -m py-rustvello/Cargo.toml

.PHONY: test-python
test-python: develop ## Run Python tests with pytest
	@echo "🚀 Testing Python: Running pytest"
	@uv run python -m pytest py-rustvello/ --cov --cov-config=pyproject.toml --cov-report=xml

.PHONY: test-mixed-versions
test-mixed-versions: ## Run a 0.15.0 worker (from PyPI) beside the installed extension
	@echo "🚀 Testing Python: an older worker on the same queue"
	@RUSTVELLO_TEST_MIXED_VERSIONS=1 uv run python -m pytest py-rustvello/tests/test_mixed_versions.py

.PHONY: test-python-services
test-python-services: ## Run Python tasks on MongoDB and RabbitMQ in Docker, against the installed extension
	@echo "🚀 Testing Python: tasks on MongoDB and RabbitMQ"
	@scripts/test_python_services.sh

.PHONY: test-python-only
test-python-only: ## Run Python tests in parallel against the already installed extension (CI, after make install)
	@echo "🚀 Testing Python: Running pytest -n auto"
	@uv run python -m pytest py-rustvello/ -n auto --cov --cov-config=pyproject.toml --cov-report=xml

.PHONY: python-versions
python-versions: ## Print Python versions supported by py-rustvello metadata
	@$(PYTHON_BIN) scripts/python_compatibility.py

.PHONY: test-rust
test-rust: ## Run Rust tests
	@echo "🚀 Testing Rust: Running cargo test"
	@cargo test --workspace --exclude py-rustvello

.PHONY: test-fault
test-fault: ## Run the fault-injection suites (SQLite process kills at every publication, trigger, join, delayed-retry, retry-carry, saved-step, sleep, signal and rate-limit boundary, a waiting chain and random kills under a rate limit, a worker killed after its side effects, in-process trigger faults)
	@echo "🚀 Testing Rust: SQLite process kills, trigger outbox faults and durable retries"
	@cargo test -p rustvello --features sqlite-fault-injection \
		--test publication_crash_acceptance --test trigger_crash_acceptance \
		--test stale_owner_concurrency --test trigger_fallback_faults \
		--test durable_retry_kill --test idempotency_kill --test retry_carry_kill --test join_kill \
		--test step_kill --test wait_kill --test waiting_kill --test rate_limit_kill \
		--test saved_steps --test waits \
		-- --test-threads=1
	@echo "🚀 Testing Rust: SQLite backend with failpoints compiled in"
	@cargo test -p rustvello-sqlite --features fault-injection -- --test-threads=1

.PHONY: test-fault-postgres
test-fault-postgres: ## Run the PostgreSQL suites and process kills (needs RUSTVELLO_POSTGRES_DSN to an isolated database)
	@test -n "$$RUSTVELLO_POSTGRES_DSN" || { echo "set RUSTVELLO_POSTGRES_DSN to an isolated PostgreSQL database"; exit 1; }
	@echo "🚀 Testing Rust: PostgreSQL compliance, network gates and publication process kills"
	@cargo test -p rustvello-postgres --features fault-injection -- --include-ignored --test-threads=1
	@echo "🚀 Testing Rust: PostgreSQL trigger, delayed-retry, saved-step, sleep, signal and rate-limit process kills"
	@cargo test -p rustvello --features sqlite,postgres-fault-injection \
		--test trigger_crash_acceptance --test durable_retry_kill --test step_kill \
		--test wait_kill --test rate_limit_kill \
		-- --include-ignored --test-threads=1 postgres_

# Servers of `test-fault-mongo`: a replica set of one node and a standalone. Docker
# removes them, with their data, when they stop. The data is not in memory: it
# would fill the 4 GB that Docker often has. A transaction that a killed client leaves open ends after 3 s
# here, not after 60 s; the test that needs the default starts its own server.
MONGO_TEST_RUN = docker run -d --rm -p 127.0.0.1::27017 mongo:7 --wiredTigerCacheSizeGB 0.5 --wiredTigerEngineConfigString "file_manager=(close_idle_time=15,close_scan_interval=5,close_handle_minimum=100)"

.PHONY: test-fault-mongo
test-fault-mongo: ## Run the MongoDB suites (replica set and standalone) and process kills, also on MongoDB 3.6 and with RabbitMQ (needs Docker, starts its own servers)
	@set -e; ids=""; \
	trap 'docker stop -t 2 $$ids >/dev/null || true' EXIT; trap 'exit 130' INT TERM; \
	replica_set=$$($(MONGO_TEST_RUN) --replSet rs --oplogSize 990 --setParameter transactionLifetimeLimitSeconds=3); ids="$$replica_set"; \
	standalone=$$($(MONGO_TEST_RUN)); ids="$$ids $$standalone"; \
	mongo36=$$(docker run -d --rm -p 127.0.0.1::27017 mongo:3.6); ids="$$ids $$mongo36"; \
	rabbitmq=$$(docker run -d --rm -p 127.0.0.1::5672 rabbitmq:3.13.7-alpine); ids="$$ids $$rabbitmq"; \
	ready() { \
		tries=0; \
		until "$$@" >/dev/null 2>&1; do \
			tries=$$((tries + 1)); \
			test $$tries -lt 60 || { echo "not ready: $$*" >&2; exit 1; }; \
			sleep 1; \
		done; \
	}; \
	ready docker exec $$replica_set mongosh --quiet --eval 'try { rs.initiate({_id: "rs", members: [{_id: 0, host: "localhost:27017"}]}) } catch (e) {}; quit(db.hello().isWritablePrimary ? 0 : 1)'; \
	ready docker exec $$standalone mongosh --quiet --eval 'db.hello()'; \
	ready docker exec $$mongo36 mongo --quiet --eval 'db.isMaster()'; \
	ready docker exec $$rabbitmq rabbitmq-diagnostics -q check_port_connectivity; \
	export RUSTVELLO_MONGODB_URI="mongodb://$$(docker port $$replica_set 27017)/?directConnection=true"; \
	export RUSTVELLO_MONGODB_STANDALONE_URI="mongodb://$$(docker port $$standalone 27017)/?directConnection=true"; \
	export RUSTVELLO_MONGODB3_URI="mongodb://$$(docker port $$mongo36 27017)/"; \
	export RUSTVELLO_RABBITMQ_URI="amqp://guest:guest@$$(docker port $$rabbitmq 5672)/%2f"; \
	echo "🚀 Testing Rust: MongoDB process kills, races and an abandoned transaction"; \
	cargo test -p rustvello-mongo --features fault-injection --lib -- --include-ignored --test-threads=4; \
	echo "🚀 Testing Rust: MongoDB compliance on a replica set, then on a standalone server"; \
	cargo test -p rustvello-mongo --features fault-injection --test suite -- --include-ignored --test-threads=8; \
	RUSTVELLO_MONGODB_URI="$$RUSTVELLO_MONGODB_STANDALONE_URI" \
		cargo test -p rustvello-mongo --features fault-injection --test suite -- --include-ignored --test-threads=8; \
	echo "🚀 Testing Rust: MongoDB trigger, delayed-retry, saved-step, sleep, signal, concurrency- and rate-limit process kills"; \
	cargo test -p rustvello --features sqlite,rabbitmq,mongodb-fault-injection \
		--test trigger_crash_acceptance --test durable_retry_kill --test step_kill \
		--test wait_kill --test limit_kill --test rate_limit_kill --test saved_steps \
		-- --include-ignored --test-threads=3 mongodb_; \
	echo "🚀 Testing Rust: no lost run without transactions (MongoDB standalone and 3.6, with and without RabbitMQ)"; \
	cargo test -p rustvello --features redis,rabbitmq,mongodb3,mongodb-fault-injection \
		--test lost_run_kill -- --include-ignored --test-threads=2 mongodb_

.PHONY: test-fault-redis
test-fault-redis: ## Run the Redis suites and process kills (needs Docker and openssl, starts its own server)
	@set -e; redis=$$(docker run -d --rm -p 127.0.0.1::6379 redis:7.4.1-alpine); \
	trap 'docker stop -t 2 $$redis >/dev/null || true' EXIT; trap 'exit 130' INT TERM; \
	export RUSTVELLO_REDIS_URI="redis://$$(docker port $$redis 6379)/"; \
	echo "🚀 Testing Rust: Redis suites"; \
	cargo test -p rustvello-redis --features fault-injection -- --include-ignored --test-threads=1; \
	echo "🚀 Testing Rust: Redis delayed-retry, saved-step, sleep, signal and delivery process kills"; \
	cargo test -p rustvello --features sqlite,rabbitmq,mongodb3,mongodb-fault-injection,redis-fault-injection \
		--test wait_kill --test step_kill --test durable_retry_kill --test lost_run_kill \
		-- --include-ignored --test-threads=3 redis_

.PHONY: test
test: test-rust test-fault test-python ## Run all tests (Rust + fault suites + Python)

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

.PHONY: test-docker
test-docker: ## Run ignored Docker backend compliance suites
	@cargo test -p rustvello-redis -p rustvello-postgres -p rustvello-mongo -p rustvello-mongo3 -p rustvello-rabbitmq -- --ignored --test-threads=1

.PHONY: test-stress
test-stress: ## Run fast in-memory contention tests
	@cargo test -p rustvello --test concurrency_stress_tests

.PHONY: test-local-cluster-capture
test-local-cluster-capture: develop ## Verify native Rust/Python retry propagation
	@cargo test -p rustvello test_retry_on_failure -- --nocapture
	@uv sync --extra telemetry
	@uv run python -m pytest py-rustvello/tests/test_trace_context.py -q

.PHONY: test-soak
test-soak: ## Run ignored high-volume and SQLite contention tests
	@cargo test -p rustvello --test concurrency_stress_tests -- --ignored --test-threads=1
	@cargo test -p rustvello-sqlite --test stress -- --ignored --test-threads=1

.PHONY: monitor-demo
monitor-demo: ## Open the monitor of a small shop that works until Ctrl-C, on port 8765 (or MONITOR_PORT)
	@KEEP_ALIVE=1 RUST_LOG="$(MONITOR_DEMO_LOG)" cargo test -p rustvello-monitoring --test monitoring_demo shop_with_live_work -- --exact --nocapture

.PHONY: monitoring-load
monitoring-load: ## Generate a cross-language monitoring dataset and keep the dashboard open
	@KEEP_ALIVE=1 RUST_LOG="$(MONITORING_LOAD_LOG)" cargo test -p rustvello-monitoring --test monitoring_load monitoring_cross_language_load_fixture -- --ignored --nocapture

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

.PHONY: fuzz
fuzz: ## Run fuzz targets for a short duration (CI-friendly, requires nightly)
	@echo "🚀 Running fuzz targets (30s each)"
	@cargo +nightly fuzz run fuzz_json_trigger -- -max_total_time=30
	@cargo +nightly fuzz run fuzz_toml_config -- -max_total_time=30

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
