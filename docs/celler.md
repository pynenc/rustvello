# Celler

Celler is a store that comes with Rustvello: it keeps the queue, the runs, their results,
triggers and large values without a database server.

```{warning}
Celler is **optional and new**. It is not yet used in production, it is never the default,
and nothing else in Rustvello needs it. For work that you cannot lose, use SQLite or a
database that you already run ({doc}`storage-and-permissions`).
```

The address says how it runs:

| Address                             | Where the data is                      | Who can use it                                             |
| ----------------------------------- | -------------------------------------- | ---------------------------------------------------------- |
| `auto:<folder>`                     | In a folder                            | All processes of this machine, with nothing to set up      |
| `memory:`                           | In the memory of the process           | That process; for tests                                    |
| `./tasks.celler` or `file:<folder>` | In a folder                            | One process at a time                                      |
| `celler://host:port[,host:port]`    | In the folders of one to three keepers | Any number of processes, with keepers that you run         |
| `auto:<folder>?join=<names>`        | In a folder on each named machine      | Any number of processes on several machines (experimental) |

This page is for those who start a store and want to know what it does when something breaks.
Settings, metrics, Kubernetes and the tools are in {doc}`celler-operations`.

## With nothing to set up

Start workers, and the store is there:

````{tab} Python
```python
app = App(app_id="shop", backend="celler", celler_url="auto:./tasks.celler")
```
````

````{tab} Rust
```rust
fn main() {
    // This program can be its own keeper. Without this line the program `rustvello` is used.
    rustvello::celler::auto::keeper_main();
    // .. then the program itself, with
    // Rustvello::builder().app_id("shop").celler("auto:./tasks.celler", "shop")
}
```
````

The first process that needs the store starts a **keeper**: a process of its own that holds the
folder. The others find it through a file in the folder `auto` inside the store.

- **A worker that dies does not take the store along.** The keeper is not a part of it, and Ctrl-C
  in the terminal of a worker does not reach the keeper.
- **When the keeper dies, whoever needs it next starts it again.** Calls wait meanwhile, as with any
  keeper. Nothing that was answered is lost.
- **It ends 60 seconds after its last client has gone.** `celler_settings={"linger_seconds": 300}`
  changes that.
- **It listens on this machine only**, with a secret that it makes for the folder. On Unix only the
  user who started it can read that file, so processes of another user cannot use the store. On
  Windows the file has the rights of the folder.
- **After an update of your program, its first new process replaces the keeper**: the old one finishes
  what it has begun and ends, and the new program starts its own. Processes of the old version go on
  with that one. A keeper that you started yourself (`rustvello celler up`, a service) is never
  replaced: restart it.
- Its output is in `auto/keeper.log`, at most 1 MiB. When it does not start, the error shows its
  last lines.
- The settings of the store count for the process that starts the keeper. Give all processes the
  same.

`auto:` without a folder is `./rustvello.celler`, in the folder where the process runs.

In Python the keeper runs with the same interpreter. In Rust it is the program itself when it calls
`keeper_main()`; else the one that `RUSTVELLO_KEEPER_PROGRAM` names, then `rustvello` beside the
program, then on the `PATH`.

`rustvello celler up --folder ./tasks.celler` runs the same keeper in the foreground, for example
under systemd. It does not end by itself.

Every process has to be in the same machine and the same container. Containers that only share a
disk cannot reach each other's keeper: give them `celler://`.

### Several machines

```{warning}
Experimental: do not use it for work that you cannot lose.
```

Name the machines that keep a copy, the same on all of them:

```text
auto:/var/lib/celler?join=keeper-1.example.org:7717,keeper-2.example.org:7717,keeper-3.example.org:7717
```

A process on one of these machines starts the keeper there. On any other machine it only uses the
store. The keepers agree among themselves who writes. For that more than half of them have to be
there: use three.

- **They need a secret**, because other machines reach them: `celler_secret`, or the environment
  variable `RUSTVELLO_CELLER_SECRET`, the same everywhere. Without it the start is refused. It also
  encrypts what they say: take a long random one.
- **Which machine is this?** Its host name and its addresses are compared with the names. When that
  is not enough, `celler_settings={"auto_name": "keeper-2.example.org"}` says it. The log says what
  was decided.
- **These keepers do not end by themselves**, because each one holds a copy. Stop one with SIGTERM.
  When one dies, a process of the same machine starts it again.
- **Update all machines, one after the other.** A keeper is replaced when a process of the new version
  starts on its machine.

## In one process

````{tab} Python
```python
from rustvello import App

app = App(app_id="shop", backend="celler", celler_url="./tasks.celler")
```
````

````{tab} Rust
```bash
cargo add rustvello --features celler
```

```rust
let app = Rustvello::builder()
    .app_id("shop")
    .celler("./tasks.celler", "shop")
    .build()
    .await?;
```
````

The process that opens the folder has it to itself. Its threads share the store. A second
process gets an error that names the folder and the command further below. So
`python -m rustvello.worker --workers 4` works on a folder, and `--processes 4` does not.

One folder can hold several apps. Each sees only its own data.

## With keepers that you run

A **keeper** is a process that holds the folder and answers the others over the network.
It is part of the command-line program. Python apps can also run it without that program, with
`python -m rustvello.celler serve --config keeper.toml`.

```bash
cargo install rustvello-cli
rustvello celler serve --folder /var/lib/celler --listen 0.0.0.0:7717 --secret-file /run/secrets/celler
```

The apps use its address:

````{tab} Python
```python
app = App(
    app_id="shop",
    backend="celler",
    celler_url="celler://keeper-1.example.org:7717",
    celler_secret=os.environ["CELLER_SECRET"],
)
```
````

````{tab} Rust
```rust
use rustvello::celler::OpenOptions;

let options = OpenOptions {
    secret: Some(std::env::var("CELLER_SECRET")?),
    ..OpenOptions::default()
};
let app = Rustvello::builder()
    .app_id("shop")
    .celler_with_options("celler://keeper-1.example.org:7717", "shop", options)
    .build()
    .await?;
```
````

With a secret, all that workers and keepers say to each other, and keepers among themselves, is
**encrypted** with TLS 1.3 (Transport Layer Security). You need no certificates: both sides prove that
they know the secret, and it is never sent. Without a secret a keeper listens on its own machine only,
and nothing is encrypted there.

- **Whoever knows the secret can read and change everything** in the store.
- **Use a long random one**, for example from `openssl rand -hex 32`. Somebody who gets between a worker
  and a keeper can try short ones until one fits.
- The port for [probes and metrics](celler-operations.md#watching-a-keeper) is not encrypted.

A keeper that gets SIGTERM finishes what it has begun, hands over to another keeper if there
is one, and ends. While no keeper answers, the apps wait and try again, for 30 seconds in the
usual settings.

Workers do not ask again and again for work. An idle worker waits at the keeper and is woken when a
run is there for it: one new run wakes one worker. So many idle workers cost next to nothing.

An answer waits until every keeper has what it shows, and for nothing else. A read of a run that
nobody changes at this moment comes back at once, also while the disk is slow. When more calls come
than the store can decide, those that end a run or begin one go first.

Each setting is an option of `serve`, or a line of a file for `--config`:

```toml
folder = "/var/lib/celler"
listen = "0.0.0.0:7717"
secret_file = "/run/secrets/celler"

[store]
memory_bytes = 2147483648
```

### Two or three keepers

Several keepers hold copies of the same store. One of them, the writer, decides. A change is
answered when every keeper on the list has it on its disk. When the writer is lost, another
keeper goes on by itself.

```{image} _static/figures/celler-how-light.svg
:alt: Workers send a change to the keeper that writes; it is answered when every keeper on the list has it on disk; a referee says who writes
:class: only-light
```

```{image} _static/figures/celler-how-dark.svg
:alt: Workers send a change to the keeper that writes; it is answered when every keeper on the list has it on disk; a referee says who writes
:class: only-dark
```

They need a **referee**: a small record outside the keepers that says who writes and who is on
the list. Without it, two keepers that cannot reach each other could both go on.

```{warning}
With a file as the referee, **all keepers of a store run on one machine**; the file must not be
on a network disk. This helps when a keeper process dies or hangs, and when one of several disks
is lost. It does not help when the machine is lost. A keeper that is paused in the middle of a
write to that file holds up a change of the writer until it goes on or is ended.

Referees for several machines, `kubernetes:<namespace>/<name>` and the address of a bucket
(`s3://..`, `gs://..`, `az://..`), are **experimental**. The one for Kubernetes was started once on
a real cluster, but not tested there with faults; the bucket was tested only against a stand-in. Do
not use them for work that you cannot lose.
```

Each keeper has a folder and a port of its own, and all have the same referee and secret:

```toml
folder = "/disk-1/celler"
listen = "127.0.0.1:7717"
secret_file = "/run/secrets/celler"
referee = "file:/var/lib/celler-referee"
```

The apps name all keepers: `celler://127.0.0.1:7717,127.0.0.1:7718,127.0.0.1:7719`. They find
the writer themselves, and again after it changed.

| Setting     | Default | What it does                                                                  |
| ----------- | ------- | ----------------------------------------------------------------------------- |
| `floor`     | 2       | Submits wait while fewer keepers than this have every change                  |
| `limit_ms`  | 5,000   | A writer that misses an answer of another keeper for so long stops answering  |
| `silent_ms` | 8,000   | A keeper that is silent for so long leaves the list, or is replaced as writer |
| `start_ms`  | 20,000  | A new writer that does not serve after this time may be replaced              |

`silent_ms` has to be longer than `limit_ms`, and `start_ms` more than twice `silent_ms`.

Give all keepers the same times. When `limit_ms` of one is more than twice as long or as
short as that of the writer, it does not come onto the list, and the log says so.

What the keepers do by themselves:

- **A keeper that was killed** leaves the list at once when its machine answers that nobody is there.
  One that is only silent leaves after `silent_ms`.
- **Below the `floor`** the writer goes at most half as fast as the keeper that is closest to it. So
  one with a slower disk or network reaches it too, and submits are answered again. A keeper that
  stops moving is not waited for.
- **A copy that is much slower than the others** leaves the list while enough others are on it, so
  that one bad link or disk does not slow everybody. It comes back by itself when it is fast again.
  The status says `SLOW COPY`.

**Give a keeper 60 seconds to stop.** Most stop at once. One that has the only full copy, while
another one still gets it, waits up to 50 seconds for that. If it has to go before, the log says
`LAST COPY` and names its folder: keep that folder and start a keeper on it again. In Kubernetes
this time is `terminationGracePeriodSeconds: 60`, as in the
[manifests](celler-operations.md#in-kubernetes); in Docker `--stop-timeout 60`; in systemd
`TimeoutStopSec=60`.

### The keepers as their own referee

With
`referee = "peers:keeper-1.example.org:7717,keeper-2.example.org:7717,keeper-3.example.org:7717"`,
the same on each of the three, the keepers agree among themselves who writes, and no other service
is needed. More than half of them have to be there for a change of the writer. Name three: with two,
the loss of either one stops any change. This is as experimental as keepers on several machines.

The store goes on without the first keeper that is lost, but not without the second. So the status
says `SEAT LOST` from the first one on, with its name and what to do. A keeper comes back at its old
address **and with its old folder**. A new, empty folder at the old address does not vote: the line
says how to give it the file `seat/votes` of another keeper.

### A new version

**Update the keepers first, one at a time, then the workers.** Begin with the copies, take the
writer last, and wait for `OK` in `rustvello celler status` between two of them. A keeper talks to
older workers as long as both know one version of the messages. If not, the error says which side to
update.

The new version goes on with the format that the store has, so each keeper can still go back to the
version before. When a version brings a new format, the changelog says so. Run this when all keepers
have the new version and nobody wants to go back:

```bash
rustvello celler finalize keeper-1.example.org:7717 --note "all keepers updated" --yes
```

Ask the writer. It refuses while a keeper on the list cannot read the new format or was not heard.
Nothing stops for it and nothing is written again. There is no way back: older versions refuse to
open the store.

## When something goes wrong

The store does the usual repairs by itself. You do not have to be there.

### The disk is slow, full of errors or away

A flush that takes longer than a second (`stall_ms`), or fails, does not stop the work. The keeper
goes on in the **shared memory of its machine** (`/dev/shm` on Linux) and tries the disk every
quarter of a second. When the disk is back, the keeper writes to it everything it missed, reads it
back and compares it. Only then does it count as being on the disk again.

```{image} _static/figures/celler-refuge-light.svg
:class: only-light
:alt: "One keeper over time: its disk hangs, answers stand on memory, the disk catches up"
```

```{image} _static/figures/celler-refuge-dark.svg
:class: only-dark
:alt: "One keeper over time: its disk hangs, answers stand on memory, the disk catches up"
```

An answer says that a change is kept. What that stands on at each moment:

| Where the change is                          | What loses it                                                                 |
| -------------------------------------------- | ----------------------------------------------------------------------------- |
| On the disks of two or three keepers         | All of these disks at once                                                    |
| On one disk and in the memory of another one | The disk and the other machine together                                       |
| Only in the memory of several machines       | All these machines go down before a disk is back                              |
| Only in the memory of one machine            | **That machine goes down** before the disk is back. A killed process does not |

**The program that submits is told**, so it can keep a copy of what must not be lost:

```python
order = place_order(basket_id)
if order.saved_on == "memory":
    keep_a_copy(basket_id, order.id)
```

- `"disk"`: every keeper on the list has the run on its disk. `"memory"`: at least one of them has it
  only in memory. In a batch it is the same for all runs of one block.
- It says what was true when the store answered the submit, and does not change later. What is true now
  is in `rustvello celler status` and on the store page of the monitor. A worker or an app also logs a
  warning when the first answer stands on memory, and a line when they stand on disks again.
- It is `None` for the other backends, for a store in `memory:`, and for what is no submit: a step of
  `then`, and a saved step that a workflow finds again.
- In Rust: `handle.saved_on()`, an `Option<SavedOn>`.

What else to know:

- A process or machine that was paused does not take its disk for a slow one when it wakes up.
- The status says `IN MEMORY`, the store page of the monitor shows the time in stripes, and the
  risk goes up. Nothing of this is silent.
- A keeper that lost its memory with changes that its disk did not have **knows it** when it
  starts, and does not become the writer. It gets the rest from another keeper. When no other
  keeper has it, a person decides (`takeover`, `accept-loss`).
- At most `refuge_bytes` (256 MiB) are only in memory, and at most half of what the memory folder has
  left. In a Kubernetes pod `/dev/shm` has 64 MB, unless you give it more. When it is used up, or the
  memory folder has no room at all, answers wait for the disk: nothing is confirmed from the memory of
  the process alone.
- When the disk answers again it gets what it missed while work goes on. Only for the last small
  rest changes wait: a few flushes long. If that is not enough after ten times `stall_ms`, work goes
  on and it is tried again later.
- **Do not restart a keeper that is `IN MEMORY`, and do not restart its machine.** One that is told to
  stop waits for its disk, up to 45 seconds, and says so. If that is not enough, start it again on the
  same machine, before that machine restarts.
- `refuge = false` turns this off: answers then wait for the disk, and a keeper whose disk fails
  stops writing. It is also off where the system has no `/dev/shm`, as on macOS, unless
  `refuge_folder` names a folder in memory.
- A writer that cannot **read** its disk gives the work to another keeper at once. The callers only
  wait a moment.
- "Too many open files" is not a broken disk. A keeper raises its own limit, keeps some files free for
  its log, and takes only as many connections as fit.
- After its machine stopped in the middle of catching up, a folder needs one start of its keeper
  before `verify`, `repair` and the other tools read it. They say so.

### A keeper looks after itself

Each keeper does this alone, also when no worker runs:

- It **slows new submits** before its memory is full. What is queued goes on, and no submit waits
  longer than 10 seconds for this. The status says `SLOWED`.
- It makes its **cache smaller** while the machine has little free memory.
- It **gives memory back** to the system after a peak of work (on Linux with glibc).
- It uses a quiet time for a **snapshot**, so that the next start is short.
- On a **nearly full disk** it lets the oldest log go before its time. `status` says how far back
  `restore` can still go.
- It **tests itself**: every 10 seconds the writer makes a small write. When that does not come
  back, the status says `NOTHING GETS THROUGH`.

### Somebody looks after it

The [atomic service](monitoring/index.md), the small job that one worker at a time does for all,
looks at all keepers together, every 15 seconds. It acts when it has seen the same thing more than
once, and writes what it did and why into the diary of the store:

| It sees                                                                        | It does                                                                 |
| ------------------------------------------------------------------------------ | ----------------------------------------------------------------------- |
| The writer works on memory, or its disk is five times slower                   | Moves the writer to a keeper with a good disk, at most every 10 minutes |
| Only one keeper is left; a disk, or the memory that stands in for it, fills up | Tells a person: in the log, the diary and the metrics                   |

Without a worker nobody moves the writer away from a slow disk. The keepers still go on without a disk
and still replace a writer that is gone: that is their own work.

### The keepers do not hear each other

When the writer changes or does not answer, clients ask the other keepers by themselves. Calls are
repeated at once. Workers that wait for work come back spread over two seconds, so that they do not
all arrive together.

A writer that hears no other keeper cannot know whether the others are gone or it is cut off itself.
So:

- **When several are silent at once, or messages go in one direction only, it gives its role away**,
  because then it is more likely the one that is cut off. If another keeper takes the role, work
  goes on there. If nobody does, it takes the role back. It tries this a few times only, then it
  goes on alone.
- **A keeper that a person made the writer keeps the role.** It never gives it away for this reason.
- **Replace a dead keeper with a new one** as usual: the answer of the newcomer shows the writer
  that it is not cut off, and it goes on.
- **The last keeper that leaves listens for a moment first.** If the one that should go on is gone
  too, it takes the role, so that a new keeper can still get its copy.

```{warning}
What two places cannot know: when one keeper is broken for good **and** another one is away at the
same moment, nobody can tell which of the two that are left is cut off. The store may then wait. It
goes on when the other one is back, or when a person decides: look at `status` of each keeper and
run `rustvello celler takeover <host:port> --note <why> --force` for the one that has the most.
```

### A clock is wrong

The wall time of a store (delays, retries, schedules, history) comes from the clocks of all keepers, and
one wrong clock does not count against two good ones. Leases and time limits use steady clocks, so a
wrong clock never makes a worker or a keeper count as dead. The worst case, a clock that is a day ahead:

- **Three keepers:** nothing happens, and the page **Store** names the machine.
- **Two keepers:** the store goes by the earlier clock, so its time stays right, and the page says that
  the clocks differ.
- **One keeper:** the store has no other clock and follows it. What was due within that day comes at
  once. When the clock is right again, the store goes at half speed until the two meet, here for two days:
  a delay of one hour takes two. Its time never goes back.

A copy with a wrong clock takes over last, 20 seconds (`start_ms`) after the others, and only when no
other one does.

## What survives what

"Answered" is a change for which the caller got its answer: a submitted task, a stored
result.

| What happens                          | One process, or one keeper                                                   | Two or three keepers on one machine                                                      |
| ------------------------------------- | ---------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------- |
| A worker dies                         | Nothing is lost; its runs start again                                        | The same                                                                                 |
| The process with the store is killed  | Nothing answered is lost; work waits until it is back                        | Nothing answered is lost; another keeper goes on after a pause                           |
| The disk hangs or is away for a while | Work goes on in memory. **If the machine goes down meanwhile, that is lost** | Work goes on; nothing answered is lost unless all of them go down                        |
| The power fails                       | Nothing answered is lost, if the disk keeps what it said it has kept         | The same                                                                                 |
| One disk is gone                      | **Everything is lost**, unless you have a copy                               | Nothing answered is lost, if each keeper has a disk of its own                           |
| The machine and its disks are gone    | **Everything is lost**, unless you have a copy                               | **Everything is lost**, unless you have a copy                                           |
| Only one keeper is left               | -                                                                            | Submits wait until a second one has a copy (`ONE COPY`); the client asks again by itself |
| The referee cannot be read            | -                                                                            | Work goes on; a keeper that is lost meanwhile stops it                                   |

A worker that dies with a run in its hands before it began it: the keeper sees that the connection
ended and offers the run again at once. When a whole machine or its network goes away without a
word, that takes 6 seconds, and 60 when the writer is lost in the same moment.

A task can run twice, as on every backend: make its effects [idempotent](idempotency.md).
What the tests prove, and what is only best effort so far, is in the
[guarantee matrix](guarantees.md), rows `celler` and `celler-memory`.

## Backups

`rustvello celler backup` copies a store into a new folder, also while it runs, and checks the copy:

```bash
rustvello celler backup keeper-1.example.org:7717 /backups/monday --secret-file /run/secrets/celler
```

It takes a folder too. Put the copy on another machine.

To go on with it, or to go back in time, make a new store from it:

```bash
rustvello celler restore /backups/monday /data/new --at 2026-12-31T18:30:00Z
```

- **The old folder is never changed.** The new one is a store of its own with an id of its own, and
  `restored-from.txt` in it names the old one. So nothing mixes the two: programs that know the old
  store refuse the new one until they are started again.
- Large arguments and results of runs that were removed since are not in it. `restore` names them.

With several keepers, stop them all first. Name another file or ConfigMap as their referee, because
the old record belongs to the old store. Then start one keeper on the restored folder, and the
others with empty folders, which they fill from the first one:

```bash
rustvello celler start --from /data/new --note "back to Thursday" --config keeper.toml
```

## Moving an app to Celler

`rustvello celler import` brings the runs of an app from the store that it has now into a new one:

1. **Stop the app**: all its workers, and every program that submits runs.
2. **Import its runs** into a new folder:

   ```bash
   rustvello celler import ./tasks.celler --app-id shop --from ./tasks.db
   ```

   `--from` is a SQLite database as `--db-path` names it, or an address: `postgres://..`,
   `redis://..` or `mongodb://..`. Put an address with a password into the environment variable
   `RUSTVELLO_IMPORT_FROM` instead. When the queue is in RabbitMQ, name the MongoDB database: the
   runs are there.

3. **Change one line** of the app, for example to `backend="celler"` with
   `celler_url="auto:./tasks.celler"`.
4. **Start it.**

No run in the old store changes, so you can go back to it. Like any start of this version, the import
adds tables and columns there that are missing. The new folder appears when everything is in it and was
checked. An import that fails or is stopped leaves none. Only after a kill a folder
`.celler-import-..` can be left beside it: delete it.

**What comes along:** the runs with their arguments, results, errors, history, retries and parents,
workflows with their saved steps and the signals that came early, large values, and the records of the
workers. Queued runs keep their queue, their priority and their order, and a delayed one its time. A
run that is submitted again with the same key, or by a workflow that goes on, is the one that came
along.

**What does not** is counted first. When there is any of this, the import says how many, and copies
nothing:

- **Runs that a worker has**, also those that wait for the result of another run. With
  `--restart-running` they are queued again, as after the loss of a worker. So they may start twice.
- **Joins that are not finished, runs in the line of a rate limit, and triggers that fired and have
  not submitted their run.** Start the old app again until it has done them.
- **Queued runs whose queue is in RabbitMQ.** The database does not show their priority. Say
  `--priority '*=0'` when no task has one, else for example `--priority 'python::billing.*=5'`.

`--finished-only` takes the finished runs and leaves all others where they are.

Triggers are not copied: the app registers them again when it starts. Past events and the list of past
trigger runs stay in the old store.

## Limits

- **What is not finished lives in memory.** Queued and running work has to fit into
  `memory_bytes`. Long arguments and results lie on the disk, and finished runs move to
  files there. The saved steps of a workflow stay in memory until it ends.
- **When a budget is used up, new submits are refused** with "store full". Work that is
  queued goes on, and its results are taken.
- **One keeper decides.** More keepers make the store safer, not faster. When the writer
  dies or is cut off, all work pauses until the others are sure of it: 8 to 9 seconds with the
  usual settings. One that is told to stop hands over before it goes.
- **Several machines are experimental.** Keepers there need a referee in Kubernetes, in a bucket or
  among themselves (`peers:`), and none of these has seen much real use.
- **Ids of removed runs stay refused for a while.** A run that was removed (retention, or a
  purge) is not run again by a late repeat of its submission: its id is refused for 7 days
  after the run was removed. The store forgets the oldest ids earlier when they take more than a
  sixteenth of `memory_bytes`.
- **Joins that are over stay for a day**, then they are gone from the monitor too. When all joins
  take more than a sixteenth of `memory_bytes`, the oldest that are over go earlier. Open joins
  always stay.
- **Events, trigger runs and used conditions** stay as long as the settings say, but take an eighth
  of `memory_bytes` at most: then the oldest go first. A trigger run whose run is not queued yet
  always stays.
- **Names stay.** The store keeps each name of an app, task, queue and event code for ever: do not
  put ids or dates into them.
- **Workers that are gone are forgotten** about an hour after they count as dead, when no run names
  them.
- **One call is 64 MiB at most**, for example one block of submits. A larger one is refused at once
  with an error that says so. Large arguments and results go as files and do not count.
- **A keeper takes as many connections as its limit for open files allows** (`ulimit -n`; it raises
  the soft limit by itself). A worker process has one or two, and one more for large values. When
  the keeper is full, new clients hear "too many connections, limit N" and try again.
- **The way back is for finished runs.** [`export`](celler-operations.md#tools) copies the runs of an
  app into a SQLite database, but not their places in the queues.
- **Queue and state together.** With the queue in RabbitMQ and the rest in Celler, a
  submission is two writes, as with every backend next to RabbitMQ.
