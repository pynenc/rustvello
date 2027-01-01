# Monitoring Test Fixtures

These commands keep the dashboard fixtures easy to refresh while monitoring
changes are under review. Most tests shut the server down automatically; add
`KEEP_ALIVE=1` when you want to open the printed URL in a browser.

`-- --nocapture` is the Rust test harness flag that shows stdout and stderr
from the test. It does not hide logs. `RUST_LOG` decides which tracing events
are emitted.

## See The Monitor With A Live App

```bash
make monitor-demo
```

It starts the monitor of a small shop at `http://127.0.0.1:8765` and prints what to look at. When
the port is taken, it uses a free one and prints that. `MONITOR_PORT=9000 make monitor-demo` picks
another port.

The shop works until you press Ctrl-C. Three workers with four slots each get a little work every
five seconds, so every page has something to show:

| Look for                           | When                                                         |
| ---------------------------------- | ------------------------------------------------------------ |
| A worker that dies, runs recovered | After about 15 s, then every 3 min; it comes back after 40 s |
| Failed runs                        | `import_row` in each round of 50 s, `fetch_rates` for XAU    |
| A wait for a rate limit            | `sync_orders`, 60 a minute for each customer; `send_receipt` |
| A wait for a queue                 | `resize_image` in the queue `media`, which one worker reads  |
| A wait for a place                 | `charge_card`, two at once                                   |
| A wait for the next attempt        | `fetch_rates`, with a longer pause each time                 |
| A workflow that waits for a signal | `monthly_report`: "approval" comes about 40 s after it asks  |

Everything is in a SQLite file in a temporary directory. It is removed when you stop the demo, and
runs are forgotten an hour after they ended.
The three workers are in one process, so their host names and process numbers are made up.

The same shop is a normal test, with shorter times and without `KEEP_ALIVE`. It checks the words
on the main pages:

```bash
cargo test -p rustvello-monitoring --test monitoring_demo
```

Two checks and the pictures of the docs use this shop:

```bash
make monitoring-layout URL=http://127.0.0.1:8765    # cut or overlapping text, at six window widths
make monitoring-smoke URL=http://127.0.0.1:8765     # every page answers
make monitoring-pictures URL=http://127.0.0.1:8765  # retake docs/_static/img/monitor-*.webp
```

## Workflow Comparison Fixture

Seed 32 completed runs with different durations, task counts, and worker counts:

```bash
KEEP_ALIVE=1 cargo test -p rustvello-monitoring --test pages \
  test_workflow_comparison_pages -- --nocapture
```

Open the printed `/workflows/rust::test.process_order` URL. The fixture spans
multiple pages and supports selection, timeline drilldown, and invocation lists.

For automated desktop/mobile browser validation, install Playwright in a
temporary tooling directory (no frontend build dependency is required):

```bash
npm install --prefix /tmp/rustvello-browser playwright
/tmp/rustvello-browser/node_modules/.bin/playwright install chromium
PLAYWRIGHT_MODULE=/tmp/rustvello-browser/node_modules/playwright \
  node scripts/monitoring_workflows_browser.cjs http://127.0.0.1:PORT
```

The script checks selection, pagination, empty selection after reload, chart
rendering, mobile page overflow, and main navigation. Screenshots are written to
`/tmp/rustvello-workflows-desktop.png` and `/tmp/rustvello-workflows-mobile.png`.

With `PLAYWRIGHT_CHANNEL=chrome` it uses the Chrome that is installed.

## Rate Limits Fixture

Two customers with a limit of 60 starts per minute each. The runs are submitted 20 seconds
after the start, so that a recording can begin first:

```bash
cargo test -p rustvello-monitoring --test pages \
  rate_limit_clip_fixture -- --ignored --nocapture
```

Open the printed URL and add `/rate-limits`. To record the clip of
[Rate limits](../rate-limits.md#see-it-in-the-monitor) (needs `ffmpeg` and the Playwright of
the section above), start this within 15 seconds:

```bash
PLAYWRIGHT_MODULE=/tmp/rustvello-browser/node_modules/playwright \
  node scripts/monitoring_rate_limits_clip.cjs http://127.0.0.1:PORT docs/_static
```

## Cross-Language Timeline Fixture

Small fixture for validating task language, runner language, executor badges,
status history, family tree links, and timeline rendering.

```bash
KEEP_ALIVE=1 RUST_LOG=rustvello=debug,rustvello_monitoring=debug \
  cargo test -p rustvello-monitoring --test pages \
  test_timeline_renders_complete_invocation_history -- --nocapture
```

Open the printed `/invocations/timeline` URL for the timeline and `/log-explorer`
for the Log Explorer.

## Large Cross-Language Load Fixture

Generates several hundred Rust and Python-language workflow roots through
triggers and direct submissions. The roots call across language boundaries,
route CPU work to dedicated Rayon queues, route IO-like Python work to IO
queues, and run multiple Rust/Python runner groups with different concurrency
levels. The test also emits live trigger events after the runners start and
waits for at least one atomic-service execution, so `/atomic-service` and Log
Explorer have real management-loop data to inspect.

```bash
make monitoring-load
```

Equivalent direct command:

```bash
KEEP_ALIVE=1 RUST_LOG=rustvello=debug,rustvello_monitoring=debug \
  cargo test -p rustvello-monitoring --features demo --test monitoring_load \
  monitoring_cross_language_load_fixture -- --ignored --nocapture
```

Open the printed `time_range=auto` timeline URL first; it zooms around the
generated load instead of showing a mostly empty recent-time window.

Use this fixture when improving:

- timeline lane layout with Rust, Python, Tokio, and Rayon workers
- task occupancy by runtime, active-worker lines, and legend interactions
- Log Explorer parsing and cross-highlighting
- trigger-run and event detail navigation
- workflow and family-tree views with mixed-language children
- atomic-service execution visibility

## Focused Backend And Workflow Commands

Cross-language contract tests without monitoring:

```bash
cargo test -p rustvello --test it cross_language_tests:: -- --nocapture
```

Runner lifecycle, heartbeat, shutdown, and recovery behavior:

```bash
cargo test -p rustvello --test it runner_hardening_tests:: -- --nocapture
```

Workflow identity propagation and child invocation tracking:

```bash
cargo test -p rustvello --test it workflow_tests:: -- --nocapture
cargo test -p rustvello-mem --test suite workflow -- --nocapture
```

Trigger scheduling and evidence storage in the shared test suite:

```bash
cargo test -p rustvello --test it trigger_tests:: -- --nocapture
cargo test -p rustvello-mem trigger -- --nocapture
```

RabbitMQ language-queue routing with a real broker:

```bash
cargo test -p rustvello-rabbitmq --test suite language -- --ignored --nocapture
```

Run full dashboard coverage before shipping monitoring changes:

```bash
cargo test -p rustvello-monitoring --test pages -- --nocapture
```
