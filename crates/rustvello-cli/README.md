# rustvello-cli

Command-line interface for the rustvello distributed task system.

## Installation

```bash
cargo install rustvello-cli
```

## Commands

| Command                               | Description                                                                |
| ------------------------------------- | -------------------------------------------------------------------------- |
| `rustvello status <id>`               | Show the status of an invocation                                           |
| `rustvello investigate <id>`          | Print provenance, history, and runner context for one invocation           |
| `rustvello cancel <id>`               | Cancel an invocation that has not finished                                 |
| `rustvello signal <id> <name> [json]` | Send a signal to a workflow                                                |
| `rustvello list`                      | List invocations, 50 at a time (optionally of one status or task)          |
| `rustvello purge`                     | Purge all data (broker queue, invocations, results)                        |
| `rustvello celler <command>`          | Run and look after a Celler store (optional and new, see `docs/celler.md`) |
| `rustvello config`                    | Show the configuration that is in effect                                   |
| `rustvello info`                      | Show system information (version, documentation, repository)               |

## Common Options

`--db-path <path>` names the SQLite database, or a Celler store (its folder or
`celler://host:port`), and `--app-id <id>` the application.

There is no command that starts a worker: a worker needs your tasks compiled in, so it
starts from your own program (`app.into_runner().run()`).

## Examples

```bash
# List pending invocations, the last submitted first
rustvello list --status PENDING --app-id my_app --db-path tasks.db

# More of them: a longer list, or the next one (the list says what to add)
rustvello list --status PENDING --limit 1000 --app-id my_app --db-path tasks.db

# Check status of a specific invocation
rustvello status 550e8400-e29b-41d4-a716-446655440000 --app-id my_app --db-path tasks.db

# Investigate where an invocation was registered and executed
rustvello investigate 550e8400-e29b-41d4-a716-446655440000 \
  --app-id my_app \
  --db-path tasks.db \
  --format json

# Send a signal to a waiting workflow
rustvello signal 550e8400-e29b-41d4-a716-446655440000 approval '{"by": "ana"}' \
  --app-id my_app \
  --db-path tasks.db

# Purge all data (with confirmation skip)
rustvello purge --app-id my_app --db-path tasks.db --yes

# Show version and system info
rustvello info
```
