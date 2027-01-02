# Metrics and Autoscaling

Rustvello tells how many runs wait and how many run, so that you can watch it and start or
stop workers by it. There are two ways to read the numbers:

- **`GET /metrics` of the [monitor](index.md)**, in the text format of Prometheus, a program that
  collects numbers over HTTP. It works without any worker, so use it to scale from zero.
- **OpenTelemetry**, sent by the workers to the endpoint of your
  [exporter](index.md#opentelemetry-export). With zero workers nobody sends them.

## The numbers

| `/metrics`                                   | OpenTelemetry gauge                  | Meaning                                                 |
| -------------------------------------------- | ------------------------------------ | ------------------------------------------------------- |
| `rustvello_queue_waiting`                    | `rustvello.queue.waiting`            | Runs in a queue that a worker could take now            |
| `rustvello_queue_oldest_waiting_age_seconds` | `rustvello.queue.oldest_waiting.age` | How long the oldest of them waits, in seconds           |
| `rustvello_runs_running`                     | `rustvello.runs.running`             | Runs that are running, in all queues                    |
| `rustvello_active_runners`                   | `rustvello.runners.active`           | Runners with a recent heartbeat                         |
| `rustvello_triggers_due`                     | none                                 | Cron times that are over and that no worker has started |
| `rustvello_up`                               | none                                 | 1 when the backends of the application answered, else 0 |

The labels are `app_id`, and `queue` for the two whose name begins with `rustvello_queue`. In
OpenTelemetry they are called `rustvello.app.id` and `rustvello.queue`. No number has the id of a
run or a worker.

- **Waiting** is the number of `/api/queues`. A run that waits for its next attempt, sleeps or
  stands in the line of a [rate limit](../rate-limits.md) is not in it, because one more worker
  would not start it sooner. Only the few that a rate limit has called for the next start are.
- **Running** has the tasks that wait for other tasks too: they keep their slot.
- **Active runners** are worker processes, not the slots inside them. One that stops in order leaves
  at once. One that was killed counts until `runner_dead_after_seconds` (300) are over.
- **Triggers due** is the only sign of work in an app whose workers were all stopped: only a worker
  starts cron tasks. It is missing when an app has more than 500 cron conditions.

Only memory and Celler know how long the oldest run waits. The other numbers are there on every
backend. In Celler the age counts from the moment when a worker could take the run.

With RabbitMQ as the broker, waiting comes from RabbitMQ and the rest from the backend beside it.

### How they are measured

`/metrics` covers every application of the monitor, whichever one the pages show. It asks the
backends at most every 15 seconds, however many programs read it. An application whose backends do
not answer within 3 seconds has `rustvello_up` 0, and its other numbers are missing. The status is
200 also then, so that one application that is away does not hide the others.

The OpenTelemetry gauges are sent by one runner about every 15 seconds. When it stops, another one
takes over, and within about 30 seconds when it was killed. Only the persistent runner sends them,
which is also the one Python workers use; `RayonRunner` does not. In Rust, a sink of your own
implements `EventEmitter::on_app_gauges` and returns `true` from `wants_app_gauges`; without such a
sink nothing is measured.

## Which number to scale on

Scale on **waiting + running, divided by the slots of one worker** (`num_workers`, or
`--processes` in Python). That is how many workers the work of this moment fills.

```{image} ../_static/figures/scale-workers-light.svg
:alt: 24 runs wait and 24 run; the autoscaler divides 48 by 8 slots and starts three more workers beside the three there
:class: only-light
```

```{image} ../_static/figures/scale-workers-dark.svg
:alt: 24 runs wait and 24 run; the autoscaler divides 48 by 8 slots and starts three more workers beside the three there
:class: only-dark
```

1. The monitor counts what waits and what runs.
2. The autoscaler reads both numbers.
3. It divides them by the slots of one worker, and starts or stops workers.

Waiting alone is not enough. When the last run is taken, waiting is 0 although every worker is
busy, and the autoscaler would stop workers in the middle of their tasks.

Running counts all queues together. If you have one group of workers per queue, scale each group on
its waiting runs, and give it time to finish (next section).

## Let a stopped worker finish

A worker that gets SIGTERM, the signal with which Kubernetes stops a pod, takes no new work and
finishes what it runs. Kubernetes kills it after `terminationGracePeriodSeconds`, which is 30 by
default. Set it **longer than your longest task**. A run that is killed anyway is not lost: another
worker takes it back when `runner_dead_after_seconds` are over, and it starts again.

## Kubernetes with KEDA

[KEDA](https://keda.sh) is an add-on for Kubernetes that turns numbers from outside into a number of
pods, down to zero. The examples scale a Deployment `shop-worker` whose workers have 8 slots each.
The monitor runs in a Deployment of its own with a Service `shop-monitor`, so it answers when there
is no worker.

```{warning}
These two examples have not been run on a cluster yet. Try them on a test cluster first.
```

### From Prometheus

Prometheus reads `/metrics` of the monitor, and KEDA asks Prometheus:

```yaml
apiVersion: keda.sh/v1alpha1
kind: ScaledObject
metadata:
  name: shop-worker
spec:
  scaleTargetRef:
    name: shop-worker
  minReplicaCount: 0
  maxReplicaCount: 10
  triggers:
    - type: prometheus
      metadata:
        serverAddress: http://prometheus.monitoring.svc:9090
        query: >-
          sum(rustvello_queue_waiting{app_id="shop"})
          + sum(rustvello_runs_running{app_id="shop"})
          + sum(rustvello_triggers_due{app_id="shop"})
        threshold: "8" # the slots of one worker
        ignoreNullValues: "false"
```

- `sum` is needed: the metrics have different labels, and Prometheus adds only equal ones.
- `ignoreNullValues: "false"` makes a missing number an error, and KEDA then does not take it for
  zero work. Without it, a database that does not answer would stop your workers.
- The last line starts a worker for a cron task when there is none. Leave it out when
  `/metrics` does not have it, because the app has no triggers or more than 500 cron conditions: a
  number that is missing makes the whole sum empty.

### From the monitor, without Prometheus

KEDA can read the JSON of `/api/queues` itself:

```yaml
apiVersion: keda.sh/v1alpha1
kind: ScaledObject
metadata:
  name: shop-worker
spec:
  scaleTargetRef:
    name: shop-worker
  minReplicaCount: 0
  maxReplicaCount: 10
  triggers:
    - type: metrics-api
      metadata:
        url: http://shop-monitor.shop.svc:8000/api/queues
        valueLocation: "queues.default"
        targetValue: "8" # the slots of one worker
```

This is the number of waiting runs only, so workers are stopped while they still run tasks. Here the
grace period above matters most. It also does not see cron tasks, nor the runs of a worker that was
killed, and only a worker starts the first and takes back the second. With cron tasks, or when such
a run must not wait for the next submit, set `minReplicaCount: 1`. `/api/queues` is about the
application that the pages of the monitor show now, so give this monitor only one application.

## Keep the monitor inside the cluster

The monitor has no login. Whoever reaches it sees the arguments and results of your tasks, and can
purge, cancel and run again. Use a Service of type `ClusterIP`, without an Ingress, and start the
monitor [read-only](index.md#read-only-mode). See the [security notes](index.md#security-notes).
