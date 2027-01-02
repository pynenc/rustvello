# Operating Celler

Reference for those who run [Celler](celler.md) keepers: every setting, what to watch and when to be
called, Kubernetes, the tools, and what each line of the status asks for. How the store works, and
what it does by itself when something breaks, is in {doc}`celler`.

## Settings

For a store in the app's own process, pass them as `celler_settings={..}` in Python and
as `OpenOptions { store, .. }` in Rust. For a keeper they are options of `serve`
(`--memory-bytes 2GiB`) or lines under `[store]` in its file.

| Setting              | Default | What it does                                                                                                                                                                              |
| -------------------- | ------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `memory_bytes`       | 4 GiB   | Above this estimate of what is not finished, with the filters of the files of finished runs (3 to 5 MB per million runs), new submits are refused. At most 40% of the memory there is     |
| `disk_bytes`         | 0       | From 85% of this, new submits are refused. 0: only the free space of the disk counts                                                                                                      |
| `cache_bytes`        | 64 MiB  | Recently used arguments and results in memory. At most 4% of the memory there is                                                                                                          |
| `keep_hours`         | 168     | How long the log stays after a snapshot made it unnecessary; `restore` can go back so far. On a nearly full disk (60% of `disk_bytes`, or little free space) the oldest part goes earlier |
| `log_file_bytes`     | 256 MiB | Size of one log file; it is made at full size                                                                                                                                             |
| `snapshot_log_bytes` | 512 MiB | A new snapshot after so much log                                                                                                                                                          |
| `snapshot_hours`     | 6       | A new snapshot at least this often, when anything changed                                                                                                                                 |
| `scrub_hours`        | 168     | Every file is read again and compared this often                                                                                                                                          |
| `nightly_hour`       | 2       | The hour of the day (UTC, universal time) in which all rows are counted again; for apps of up to 20,000 rows the indexes are checked too                                                  |
| `cold_seconds`       | 600     | Finished runs leave the memory for a file after so long. Lists, searches and counts still have them                                                                                       |
| `cold_runs`          | 20,000  | .. when so many of one app are ready. 0: they stay in memory                                                                                                                              |
| `refuge`             | on      | Go on in shared memory while the disk is slow or away                                                                                                                                     |
| `refuge_folder`      |         | A folder in memory; `/dev/shm` on Linux. Without one, answers wait for a slow disk                                                                                                        |
| `refuge_bytes`       | 256 MiB | The most that may be only in memory. At most 9% of the memory there is                                                                                                                    |
| `stall_ms`           | 1,000   | A flush that takes longer is not waited for                                                                                                                                               |

"The memory there is" is the limit of the container, or without one the memory of the machine. Only
Linux tells it; elsewhere the values count as they are. A new store takes at least one log file of
disk space.

An app that uses a keeper has settings of its own connection instead, also in
`celler_settings` or `OpenOptions { client, .. }`: `deadline_ms` (30,000: how long a call is
repeated before it is an error; 30 minutes at most, also when the machine slept meanwhile), `start_limit_ms` (10,000: a worker does not start a run when
the yes comes later than this), `read_copies` (off: reads may go to copies, which can be a
little behind), `connections` (2 per keeper: the second one opens only while many calls wait) and
`silence_ms` (6,000: when a silent connection is given up).

The settings of several keepers, such as `floor` and `limit_ms`, are in
[Two or three keepers](celler.md#two-or-three-keepers).

## Watching a keeper

A keeper can answer programs that watch it, over plain HTTP. This is off until you name an
address, with `--metrics-listen` or in the file of the keeper:

```toml
metrics_listen = "0.0.0.0:9717"
```

| Path       | Answer                                                                                                                                                                                                                               |
| ---------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `/metrics` | Numbers in the text format of Prometheus; an OpenTelemetry Collector reads it too                                                                                                                                                    |
| `/livez`   | 200 while the process does its work, also as a copy, and while it starts or waits for others. 503: the keeper has stopped or hangs, so a new start helps. A slow or lost disk is no reason: a new start would lose what waits for it |
| `/readyz`  | 200 when the keeper takes part: as the writer that serves, or as a copy on the list. Otherwise 503, with the role and the state lines as text                                                                                        |

```{warning}
These answers need **no secret** and are not encrypted, unlike the
[connections of workers and keepers](celler.md#with-keepers-that-you-run). They show numbers, the
addresses of the keepers and the state lines, and change nothing. Keep the port inside the private
network.
```

| Metric                                                             | What it says                                                                                                                      |
| ------------------------------------------------------------------ | --------------------------------------------------------------------------------------------------------------------------------- |
| `celler_info{version}`                                             | Always 1                                                                                                                          |
| `celler_writer`                                                    | 1: this keeper is the writer                                                                                                      |
| `celler_state{line}`                                               | 1: the status shows [this line](#what-a-state-line-asks-for), for example `ONE COPY`                                              |
| `celler_epoch`                                                     | Goes up with each new writer. Only with a referee                                                                                 |
| `celler_places`                                                    | Keepers on the list                                                                                                               |
| `celler_copy_behind_frames{keeper}`                                | Frames (groups of changes) that a copy lacks: told by the writer for the others, by a copy for itself                             |
| `celler_canary_seconds`, `celler_canary_last_success_age_seconds`  | A small write that the writer makes every 10 seconds: how long the last one took, and how long ago one worked. Only on the writer |
| `celler_clients`                                                   | Clients with a connection                                                                                                         |
| `celler_connections_refused_total{why}`                            | Connections that did not get in: `full`, `secret` (a wrong one or none), `version`, `slow`, or `files` (no file handle was left)  |
| `celler_status_age_seconds`                                        | How old the numbers of the store in this answer may be                                                                            |
| `celler_accepted_position`                                         | Number of the last frame that every place has                                                                                     |
| `celler_memory_bytes`, `celler_memory_budget_bytes`                | Memory of what is not finished, and `memory_bytes`                                                                                |
| `celler_disk_bytes`, `celler_disk_budget_bytes`                    | Size of the store, and `disk_bytes`. No budget is set: the second one is missing                                                  |
| `celler_disk_free_bytes`                                           | Free space on the disk                                                                                                            |
| `celler_waiting_calls`, `celler_waiting_answers`                   | Calls that wait for their turn, and answers that wait for the disks                                                               |
| `celler_rows{kind}`                                                | Rows in memory of each kind, over all apps                                                                                        |
| `celler_large_payload_bytes`                                       | Size of large arguments and results                                                                                               |
| `celler_set_aside_calls`                                           | Calls that a person has to release                                                                                                |
| `celler_flushes_total`, `celler_flush_seconds_total`               | How often the log was brought to the disk, and how long that took all together                                                    |
| `celler_calls_answered_total`                                      | Calls that got an answer                                                                                                          |
| `celler_calls_total{line}`                                         | Calls whose turn came. `ends`: they end something or are a sign of life, and go first; then `claims`; then `rest`                 |
| `celler_calls_dropped_total`                                       | Calls that nobody waited for any more when their turn came                                                                        |
| `celler_waiting_callers`                                           | Callers that wait outside, because 10,000 calls wait already                                                                      |
| `celler_call_seconds_bucket{stage,le}`, `_sum`, `_count`           | Time of a call in each part of its way. `queue`: until its turn, `decide`, `accept`: until every place has what its answer shows  |
| `celler_long_steps_total{step}`, `celler_long_steps_seconds_total` | Steps of the thread that decides of 0.1 s or more, and their time. Nobody gets an answer meanwhile; `step` and the log say why    |
| `celler_waiting_workers{app,queue,language}`                       | Workers that wait for work                                                                                                        |
| `celler_own_work_failing{work}`                                    | 1: this work of the store itself fails again and again                                                                            |
| `celler_footing`                                                   | What answers stand on. 0: the disk, 1: the disk catches up, 2: memory                                                             |
| `celler_refuge_bytes`                                              | What only the memory of the machine has                                                                                           |
| `celler_risk`                                                      | 0: none, 1: one more fault can lose something, 2: something is lost or on one memory only                                         |
| `celler_worst_flush_seconds`                                       | The longest flush of the last ten seconds                                                                                         |
| `celler_events_total{kind}`                                        | What happened, for example `on_memory`, `disk_back`, `writer_changed`                                                             |

A number that a keeper does not know is missing; it is never a false 0. While a keeper starts or copies
the whole store, only the first few are there. All totals begin at 0 when a keeper starts or goes on in a
new folder.

**OpenTelemetry.** `rustvello celler serve` and `up` send the same events and numbers as
`rustvello.store.*`, when the usual variable `OTEL_EXPORTER_OTLP_ENDPOINT` says where to. An event is a
log record with its risk, the keeper and the reason. A keeper that `auto:` starts inside your own
program does not send them; its events are in the monitor.

**The monitor.** Its page `Store` shows who writes, what the answers stand on, how long flushes
take and what happened, on one line of time for each keeper. The timeline of the runs has the same
lines above the workers, so you can see what the store did while a run waited: see
[Store](monitoring/index.md#store). Nothing has to be set up for that: the store keeps its own diary.

What to alarm on, in the language of Prometheus:

| Alarm                      | Expression                                                                                                                                                       |
| -------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **Nothing gets through**   | `max(celler_canary_last_success_age_seconds) > 30`, or `absent(celler_canary_last_success_age_seconds)`, for 1 minute. If you want only one alarm, take this one |
| Submits wait for a copy    | `celler_state{line="ONE COPY"} == 1` for 1 minute                                                                                                                |
| The disk is over 85% full  | `celler_disk_bytes / celler_disk_budget_bytes > 0.85`. Without a budget: `celler_disk_free_bytes / (celler_disk_free_bytes + celler_disk_bytes) < 0.15`          |
| A copy falls behind        | `celler_copy_behind_frames > 100` for 5 minutes, or a number that keeps growing                                                                                  |
| The disk is slow           | `rate(celler_flush_seconds_total[5m]) / rate(celler_flushes_total[5m]) > 0.1`: more than 100 ms for each flush                                                   |
| The store is busy          | `rate(celler_call_seconds_sum{stage="decide"}[5m]) > 0.7`: the one thread that decides works most of the time                                                    |
| Anything else for a person | `celler_state{line!~"OK\|ONE COPY"} == 1` for 5 minutes                                                                                                          |

## In Kubernetes

`rustvello celler manifests` prints everything that the keepers of one store need. Look at it, then
apply it:

```bash
rustvello celler manifests --name shop --namespace shop --image example.org/rustvello:1 > keepers.yaml
```

It has three keepers, each on a machine of its own and none on a control machine, with a disk,
probes, limits, memory to go on in while a disk is away, 60 seconds to stop, an account that may
change one ConfigMap (the referee), and a budget so that work on the machines stops one keeper at a
time. The secret is not in it: the first lines say how to make a long random one. With it all
connections of workers and keepers are encrypted. Workers get one address for all keepers,
`celler://shop-celler:7717`: a client asks every address behind a name until it finds the writer.

| Option                  | Default | What it does                                          |
| ----------------------- | ------- | ----------------------------------------------------- |
| `--keepers`             | 3       | One to three                                          |
| `--storage`             | 10Gi    | Disk of each keeper                                   |
| `--storage-class`       |         | Kind of disk; without it the usual one of the cluster |
| `--allow-control-plane` | off     | Also use control machines, see the warning below      |
| `--network-policy`      | off     | Only pods of the namespace reach the store            |

The rest of this section is for those who write their own. The probes, in the container of a keeper:

```yaml
livenessProbe:
  httpGet: { path: /livez, port: 9717 }
  periodSeconds: 10
  timeoutSeconds: 3
  failureThreshold: 3
readinessProbe:
  httpGet: { path: /readyz, port: 9717 }
  periodSeconds: 5
  timeoutSeconds: 3
```

```{warning}
**Keep keepers away from the disk of etcd**, the store of Kubernetes itself, which lies on the control
machines. Both bring every change to the disk at once. In a test on small machines the keepers and
the start of their pods made etcd wait more than 12 seconds, and the control plane of that machine
started again. Use machines that only run pods, or a disk of their own.
```

Each keeper needs an `address` that the others reach, such as
`keeper-0.keepers.shop.svc.cluster.local:7717`; `0.0.0.0` is refused. With `kubernetes:` as the
referee, its service account needs `get` and `update` on that one ConfigMap. Make the ConfigMap
beforehand, without data.

Several keepers have to reach each other before they are ready. So their Service needs
`publishNotReadyAddresses: true`, and their StatefulSet `podManagementPolicy: Parallel`; without
these they can wait for each other for ever. Apps name all keepers and find the writer
themselves: they do not need `/readyz`.

Give each pod `terminationGracePeriodSeconds: 60`, and a volume in memory (`emptyDir` with
`medium: Memory`) that `refuge_folder` names and that has room for `refuge_bytes`. It counts as memory of
the container, so its limit has to fit both.

**Never put keepers under an autoscaler.** One keeper decides, so more of them make nothing
faster, and each one that comes or goes changes the list. Only workers scale.

## Tools

`rustvello list`, `status`, `investigate`, `cancel`, `signal` and `purge` take a folder or
a `celler://` address as `--db-path`. `list` shows 50 runs at a time. The other tools are under `rustvello celler`
([CLI](cli/index.md)):

| Command                            | What it does                                                                                    |
| ---------------------------------- | ----------------------------------------------------------------------------------------------- |
| `status <store>`                   | Positions, rows of each app, and what needs a person                                            |
| `verify <folder>`                  | Reads every file again and checks it, and works through the log again                           |
| `show run <folder> <id>`           | Everything the store has about one run                                                          |
| `log show <folder>`                | Every change, one after the other                                                               |
| `dump <folder>`                    | All rows as lines of JSON                                                                       |
| `export <folder> --sqlite <file>`  | The runs of one app in a SQLite database, for questions in SQL                                  |
| `import <new> --from <old store>`  | Moves an app from another database into a new store: [how](celler.md#moving-an-app-to-celler)   |
| `backup <store> <new>`             | A copy of a store in a new folder, also while it runs, and a check of it                        |
| `restore <folder> <new> --to <p>`  | A new store as it was after position `p`, or with `--at <time>` at that time                    |
| `repair <folder> --from <folder>`  | Replaces damaged and missing files with those of another keeper or a copy                       |
| `bisect <folder> [<folder>]`       | The first position where two stores, or a store and its own hashes, differ                      |
| `set-aside`, `release`, `drop-app` | Calls that were set aside, and the data of one app                                              |
| `takeover`, `accept-loss`, `start` | Decisions of a person when keepers cannot decide; each is recorded                              |
| `finalize <writer>`                | Writes the newest format from now on, after an update: [A new version](celler.md#a-new-version) |

The tools for a folder read it without changing it, also beside a running process. Only
`repair` writes into it; stop the store first.

How to make a backup and go on from one is in [Backups](celler.md#backups).

## What a state line asks for

`rustvello celler status` shows one line for each thing that is not usual. For a folder it ends with
exit code 3 when the log is damaged.

| Line                                 | What to do                                                                                                                                                                                   |
| ------------------------------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `NOT REACHED: ..`                    | Read the reason. Look whether this keeper runs, and whether this machine gets through to it. The keepers themselves may be fine                                                              |
| `STARTING`                           | Wait: a large store takes a while to load                                                                                                                                                    |
| `NOT ANSWERING for <n> s`            | Nothing, if it is over soon: it works on one very long call. In a group the keeper ends by itself after `start_ms` (20 s) and another one takes over. Alone: keep the log and start it again |
| `NOTHING GETS THROUGH for <n> s: ..` | A small test write does not come back. Read the reason, the lines of the other keepers and the disks: work stands still until one keeper writes again                                        |
| `IN MEMORY: ..`                      | Look at the disk. Work goes on, and the disk catches up by itself. Do not restart this keeper or its machine before                                                                          |
| `LOST MEMORY: ..`                    | Compare with what your callers know: answers of that time can be missing                                                                                                                     |
| `SLOWED: ..`                         | Start more workers, or raise `memory_bytes`                                                                                                                                                  |
| `ONE COPY`                           | Start another keeper, or bring the lost one back. Submits wait until then                                                                                                                    |
| `WAITING FOR <keeper>`               | Look at that keeper: a silent one is taken off the list                                                                                                                                      |
| `SLOW COPY: ..`                      | Look at the disk of that keeper and at the network to it. It comes back by itself when it is fast again                                                                                      |
| `REFEREE AWAY`                       | Work goes on. Bring the referee back before a keeper is lost                                                                                                                                 |
| `SEAT LOST: ..`                      | Do what the line says now: with the next lost seat no other keeper can take over                                                                                                             |
| `STORE FULL (memory)`                | Start more workers, or raise `memory_bytes`                                                                                                                                                  |
| `STORE FULL (disk)`                  | Free or add disk space, or raise `disk_bytes`                                                                                                                                                |
| `SET ASIDE: <n> calls`               | Look at them with `set-aside`, then `release` them. More below                                                                                                                               |
| `OWN WORK FAILS: <work>: ..`         | Read the reason. The store tries again by itself; until it works, delayed runs may not wake or old files may stay                                                                            |
| `DAMAGE: ..`                         | Run `verify` on the folder, then `repair` from another keeper or a copy                                                                                                                      |
| `HASH DIFFERENCE: ..`                | Keep a copy of the folder, then run `bisect` on it and report it                                                                                                                             |
| `CLOCK OFF: ..`                      | Set the clock of the machine that the line names. When no majority says which clock is right, compare each with the right time. A store that is ahead waits for the clocks by itself         |
| `CANNOT SERVE: ..`                   | The other keepers have a newer version, or one wrote the store: update this keeper                                                                                                           |
| `STOPPED: ..`                        | Read the reason, mend it and start the store again                                                                                                                                           |

A call is set aside when it failed twice in the same way, or when it stopped the store three times in a row. The first kind
waits for a person. The second ends by itself: it is refused for a minute, then tried again, and each time that it stops the
store once more the wait gets longer, up to an hour.
