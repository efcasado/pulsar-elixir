# Architecture

Pulsar's process tree follows the dependencies between a client, its broker connections,
and the consumers and producers that use them. The result is one ownership boundary per
Pulsar cluster and one stable process for each logical resource, even when that resource
spans several partitions and workers.

This guide explains those boundaries, what starts asynchronously, and what applications
can expect when part of the tree restarts.

<!-- Internal modules use <code> tags and are excluded from ExDoc autolinking in mix.exs. -->

## Why Does Ownership Matter?

A consumer or producer cannot work without the connection context provided by a
`Pulsar.Client`. It therefore belongs below that client, rather than beside it in the host
application's supervision tree:

```elixir
children = [
  {Pulsar.Client,
   name: :events,
   host: "pulsar://localhost:6650",
   producers: [
     [topic: "persistent://public/default/audit", name: :audit]
   ],
   consumers: [
     [topic: "persistent://public/default/orders",
      subscription_name: "order-service",
      callback_module: MyApp.OrderHandler]
   ]}
]

Supervisor.start_link(children, strategy: :one_for_one)
```

The client owns the registries used to resolve names and the broker processes used for
topic lookup. Keeping dependent resources below it prevents them from surviving a client
restart with stale registrations or connections.

Several clients can run at once. Each one has its own broker connections, registries,
consumers, producers, and configuration, so a resource belonging to `:events` does not
share runtime state with one belonging to `:analytics`.

## Public Boundaries

Applications work through four public modules:

| Module | Responsibility |
| --- | --- |
| `Pulsar.Client` | Owns one connection context and the resources using it |
| `Pulsar.Consumer` | Starts, stops, and controls logical consumers |
| `Pulsar.Producer` | Starts, stops, and publishes through logical producers |
| `Pulsar.Reader` | Provides stream-based reading through a temporary consumer |

Logical-resource operations use a registered name or the stable pid returned when a resource
starts, as documented by each function. The facades do not expose registry lookup, partition
counts, or worker enumeration. Those are topology details and can change while the logical
resource remains the same.

Acknowledgement is the exception. A message contains the broker-side id of the worker that
received it, so `Pulsar.Consumer.ack/2` and `Pulsar.Consumer.nack/2` require that worker pid.
A callback can capture `self()` and pass it, together with the message id, to asynchronous
work.

## The Client Tree

A client starts the following ownership tree:

```text
MyApp.Supervisor
└── Pulsar.Client
    ├── BrokerRegistry
    ├── BrokerSupervisor
    │   └── broker pool(s), including the configured initial pool
    │       └── broker connection(s)
    └── resources
        ├── consumers
        │   ├── ConsumerRegistry
        │   ├── ConsumerSupervisor
        │   │   └── stable consumer root(s)
        │   │       ├── topology controller
        │   │       └── consumer worker(s), one per partition
        │   └── Bootstrap
        └── producers
            ├── ProducerRegistry
            ├── ProducerSupervisor
            │   └── stable producer root(s)
            │       ├── topology controller
            │       └── producer worker(s), one per partition
            └── Bootstrap
```

Consumer and producer branches are siblings. A failure that rebuilds the consumer branch
does not take runtime producers down with it, and the reverse is also true. If the broker
infrastructure itself must be rebuilt, the resource subtree is later in the dependency
chain and is rebuilt as well. An individual broker connection loss normally affects the
workers using that connection rather than restarting every resource branch.

Each branch also has a <code>Pulsar.Client.Bootstrap</code> process. It registers declared resource
roots before branch startup completes and recreates those declarations when the branch starts
again. Topic discovery and worker initialization remain asynchronous.

### Broker Connection Pools

Each broker connection is an independent process with its own TCP stream, mailbox, frame buffer,
and pending requests. A pool keeps all consumer and producer workers for a broker from contending
on one set of those serialized resources. Increasing the pool size also opens another process and
TCP connection to every discovered broker, so it is a throughput setting rather than a worker
count.

The client-configured broker pool starts with the broker supervisor. Pools learned through topic
lookup are added to the same supervisor. Every pool has a stable URL-based child id and registers
in the broker registry, which maps service URLs to pool processes. Each pool owns
`:connections_per_broker` connection processes, one by default. Explicitly stopping a broker URL
removes that entire pool from the supervisor; a later lookup may discover and start it again.
Stopping the final pool also removes the client's discovery path. In that case an application must
explicitly start a broker URL again, or restart the client to restore its configured bootstrap pool.

Broker connection options configured on the client seed every pool. When
`Pulsar.Client.start_broker/2` creates a pool for a previously unknown URL, options passed to that
call override the client defaults for the new pool. Once the URL has a running or retained pool
child specification, later calls select or restart that pool without reconfiguring it.

Socket failures reconnect inside their connection process and do not spend the pool supervisor's
restart budget. A connection process exit does. The pool scales OTP's default restart count by its
connection count, so increasing the pool does not reduce the number of exits tolerated per
connection before the pool itself is restarted.

When a partition worker is created, its stable topology root assigns it a connection slot
round-robin and records that slot in the worker's child specification. Worker restarts retain
the assignment. A worker uses that numbered slot in whichever broker pool owns its topic.
If the slot is restarting, the worker waits for it instead of silently moving to a sibling.
Producer and consumer ids are scoped to a connection, and commands are never checked out independently. Stateless metadata lookups use
any live sibling process; if its socket is disconnected, the operation fails fast and the existing
metadata backoff retries. The consumer and producer registries map application-facing names to
stable topology roots; internal partition workers and broker pools are not exposed as public
resources.

#### Connection Telemetry

Both connection events use measurements `%{count: 1}` and include `:broker` (the connection name,
such as `"localhost:6650#2"`) and `:connection_slot` in metadata:

- `[:pulsar, :connection, :connected]` fires after each successful handshake, including reconnects.
  Metadata also contains the advertised `:max_message_size`.
- `[:pulsar, :connection, :frame_error]` fires when invalid framing forces the connection to be
  discarded. Metadata also contains `:reason`.

## Logical Resources and Stable Roots

Starting a consumer or producer creates one <code>Pulsar.Topology.Root</code> for its logical topic.
That is the pid returned to the caller, registered under its public name, and returned by
`Pulsar.Client.consumers/1` or `Pulsar.Client.producers/1`.

A non-partitioned topic has one worker directly under its root. A partitioned topic has one
worker per partition:

```text
producer topology root (:orders-producer)
├── topology controller
├── producer worker for partition 0
└── producer worker for partition 1

consumer topology root (:orders-billing)
├── topology controller
├── consumer worker for partition 0
└── consumer worker for partition 1
```

Each partition has one configured worker slot. For producers that preserves one ordered send lane and
one sequence-id and batching domain per partition. A consumer that needs several broker-side
consumers on one shared, key-shared, or failover subscription starts separately named logical
resources with that subscription. Adding partitions changes the workers below a root, but not
the root itself. This is why names, stop operations, client listings, and publishing target the
logical resource instead of a particular worker.

There is no independent worker-count setting or subscription-specific count rule to reason about.
An exclusive consumer cannot accidentally configure multiple workers for the same partition within
one resource. Separate resources can still contend for an exclusive subscription; the broker
continues to enforce subscription ownership. Shared and key-shared subscriptions distribute work
across separately named consumers, while failover subscriptions keep additional consumers on standby.

The stable root represents that logical resource across worker restarts and broker
reconnections. It remains registered and appears in client listings while operations report
that no workers are available, so the pid applications use to address the resource does not
change while its workers churn.

The client creates a random instance ID at startup. Default and dead letter producer names
sent to the broker use this ID as a suffix. Recreating a producer under the same client
reuses its broker name and its key in the client's topic-epoch store. Restarting the client
creates a new instance ID and epoch store. Explicit producer names provide a stable broker
identity across client restarts.

Consumer workers are `restart: :transient`: a callback can finish its worker with `:normal`,
`:shutdown`, or `{:shutdown, reason}` and leave it absent. The root remains a permanent child of
its client branch, so abnormal worker failures are restarted and can be passed upward. Producer
workers are permanent because they have no worker-level completion callback.

Stopping is the other half of that, and it happens at one level only. `Pulsar.Consumer.stop/2`
and `Pulsar.Producer.stop/2` take the resource's root out of whatever supervises it, which no
restart type undoes, and OTP terminates the workers below it. A callback may finish its own
consumer worker, but that intentionally does not remove the logical consumer: sibling workers
and the stable root remain. A callback that wants the whole resource stopped forwards the
notification to a process that can call the facade.

Producer publishing resolves the logical root, selects a partition worker, and sends through
it. Consumer workers receive broker messages and invoke the configured
`Pulsar.Consumer.Callback` in the worker process.

## Partitioned and Non-Partitioned Resources

Both shapes are the same resource to a caller. There is one stable root either way, and it is what
names, listings, `stop`, `await_ready` and publishing address. Each unit of work is one worker, and
stopping cascades identically. Internally, <code>Pulsar.Topology.partitions/1</code> answers
`{index, pid}` for both, with a non-partitioned topology reporting its worker at index zero, so code
routing over either shape needs no special case.

The differences all sit below that line.

**Identity.** A non-partitioned worker has the child id `{:topic, :non_partitioned}`; a partition
worker has `{:partition, index}`. Those ids are the tree's memory: reconciliation derives the set of
existing partitions from them with the pid wildcarded, which is how a stopped worker reads as
accounted for rather than a missing partition.

**What a worker is told.** A partition worker is started with `:topic` set to its own partition and
`:base_topic` to the topic the resource was configured with, alongside its `:partition` index. A
non-partitioned worker has the two topics equal and `:partition` set to `nil`. A callback can tell
which partition it handles without inspecting the tree it lives in.

**How many workers.** A logical producer or consumer has one worker for a non-partitioned topic or
one per partition for a partitioned topic.

**Discovery.** Metadata answering zero partitions means non-partitioned, and discovery then stops
polling — there is nothing for the topology to grow into. A partitioned topology keeps checking on
`:partition_discovery_interval_ms`. Growth is one-way: Pulsar topics do not shrink, so a lower
transient result never removes workers.

**Mismatches are refused rather than reconciled.** A non-partitioned topology later told it has
partitions answers `{:error, {:incompatible_topology, :non_partitioned, count}}`, and a tree holding
both a non-partitioned worker and partition workers answers `{:error, :inconsistent_topology}`.
Neither is repaired in place, because either would mean the topic changed identity underneath a
running resource.

## Startup Is Asynchronous

Starting a client or resource establishes ownership; it is not a readiness check. Resource
startup proceeds in stages:

1. The client starts its registries and supervisors.
2. A consumer or producer registers its stable topology root.
3. <code>Pulsar.Topology.Controller</code> asks <code>Pulsar.Topology.Resolver</code> for partition metadata.
4. The topology creates the required workers.
5. Workers resolve the topic broker and register or subscribe.

The public `start` call returns after step 2. This keeps broker availability and metadata
lookups out of the host application's startup path, but it means operations can observe the
resource between registration and readiness.

For example, publishing by name can return `{:error, :not_found}` before a declared
producer has been registered, and `{:error, :not_ready}` while its topology is initializing.
Applications that publish during startup or from a consumer callback should handle both.
`Pulsar.Consumer.await_ready/2` and `Pulsar.Producer.await_ready/2` provide a bounded wait for
initial topology construction and worker initialization when an application needs a startup
barrier. This readiness is a snapshot: broker availability and worker restarts can still affect
the following operation.

Initial transient metadata failures are retried with backoff by the controller. Terminal
metadata failures exit it and participate in the resource's restart budget rather than leaving
the root initializing forever. Resolver also finds the topic owner when workers connect. Once a
partitioned topology is ready, the controller periodically checks for newly added partitions and
adds the missing workers without replacing the existing ones. Pulsar topics do not shrink, so a
lower transient metadata result does not remove workers.

A worker that has been stopped is never rebuilt. Its `:undefined` child slot is what the controller
reads to know the partition is accounted for. A normally finished transient consumer worker is
likewise left absent beneath its still-running root. Setting `:partition_discovery_interval_ms` to
`false` disables later metadata checks; initial discovery still runs.

`Pulsar.Reader` builds on this lifecycle. Each enumeration creates a temporary non-durable
consumer below the selected client, waits internally for the expected workers to become
ready, and then exposes their messages as a stream. Halting the stream or failing startup
removes that temporary consumer; the client remains running. The enumeration monitors the
workers that establish its position. If one exits, Reader raises instead of accepting its
replacement: a new non-durable subscription would apply the original start position and could
replay or skip messages. The same rule applies per partition, while a newly discovered partition
can join because it has no previous cursor to recover. The failure removes the whole temporary
consumer through the public facade and does not change the worker's supervision policy.

## Declared and Runtime Resources

Resources can enter a client in two ways:

| Kind | How it starts | After a branch or client restart |
| --- | --- | --- |
| Declared | In the client's `:consumers` or `:producers` options | Recreated by Bootstrap |
| Runtime | Through `Pulsar.Consumer.start/1` or `Pulsar.Producer.start/1` | The caller must restore it |

Declared resources are appropriate when the set is known when the host supervision tree is
built. Runtime resources are useful for dynamic sets, such as one consumer per tenant, but
their owner must recreate them after the client or their resource branch restarts.

Stopping either kind through `Pulsar.Consumer.stop/2` or `Pulsar.Producer.stop/2` asks its
owning supervisor to remove it. The same API also handles a resource started directly, so
callers do not need to know which supervisor owns the root.

## Failure and Recovery

Recovery happens at the narrowest useful boundary:

- An unexpected worker failure is restarted by its root.
- A broker connection loss restarts the workers that depended on it. If their combined exits
  exhaust the shared root budget, recovery escalates as described below.
- A broker rejection a restart cannot fix, such as an incompatible schema or an `:exclusive`
  subscription already held, exits the worker like any other failure and is allowed to climb.
  A worker that is *finished* rather than failed is stopped instead, which costs no restart.
- A resource that cannot run at all is not left quietly missing; the failure reaches whatever
  supervises the client. See [Error Propagation](#error-propagation).
- A consumer branch failure is isolated from the producer branch, and vice versa.
- A client or branch restart recreates declared resources; runtime resources remain the
  responsibility of their caller.

Registry and broker lookups also account for these restart windows. Public operations return
their documented error tuples when a client, branch, registry, broker, or worker is missing
instead of making the caller exit because an internal process is temporarily unavailable.

## Error Propagation

One rule decides the shape of this: **an abnormal exit is a failure**. A transient consumer
worker may finish normally and stay absent without spending a restart. Every abnormal worker
exit, and every exit of a permanent boundary above it, participates in supervision and is
allowed to travel.

It travels one level at a time, and each level has a budget:

| Level | Absorbs | Budget |
| --- | --- | --- |
| root | worker, controller, and companion exits | `:worker_restart_intensity` |
| client branch | resources that gave up | `:resource_restart_intensity` |
| client | branches that gave up | OTP's default |

A worker that crashes is restarted in place. The worker budget is shared across the topology
controller, any companion, and all partition workers below one root. When they exhaust it, the root
exits. The client branch restarts that resource until it exhausts the resource budget, then the
failure reaches the client and whatever supervises it.

Backoff limits repeated failures while a broker remains unavailable. <code>Pulsar.Backoff</code>
holds a starting worker for its retry budget before giving up, so repeated starts against an
unreachable broker cost seconds rather than microseconds. It does not absorb the initial wave of
worker exits when an established broker connection is lost. The default root budget allows ten
restarts in five seconds: a three-partition resource can absorb three complete worker restart
waves and one additional restart. An eleventh restart in that window shuts down the root.
Several resources doing this can exhaust their client branch too; runtime resources must then
be recreated by their owner.

Both budgets are configured on `Pulsar.Client`. The client branch retains OTP's default of three
resource restarts in five seconds. The root budget of ten is a starting point for small resources,
is deliberately shared, and does not automatically scale with partition count. Adding partitions
leaves the configured recovery policy unchanged. Applications can increase `:max_restarts` to
accommodate the number of workers expected to fail together, including controller and companion
restarts. Choose `:max_seconds` alongside that count and the worker's backoff duration: a longer
window also accumulates more repeated failures. Correlated failures can rebuild the whole resource
sooner than an isolated failure; that is the chosen resource-level recovery boundary.

Stopping contributes to none of this. A resource stopped through the facade is terminated by its
parent, so it costs no restart and escalates nothing. A consumer callback's normal or shutdown exit
likewise costs no restart because that worker is transient.

What carries restart exhaustion up is that the root and every boundary above it is a `:permanent`
child. A supervisor that spends its budget exits `:shutdown`, which normally reads as an orderly
stop; it travels because `:permanent` restarts a child whatever its reason, so the level above puts
it back, watches it fail again, and spends its own budget in turn. Making a root or higher boundary
`:transient` would stop the climb there: restart exhaustion's `:shutdown` would not be restarted.

Escalation reaches the client, and the client owns every consumer and producer on it, so a
resource that cannot run takes its siblings with it. Where two things genuinely contend, as two
deployments holding one `:exclusive` subscription do, give them separate clients so that only
the one that cannot run comes down.

Whether it travels past the client is the host's to decide, and worth deciding deliberately. A
resource started at runtime is not put back once the branch is rebuilt, so nothing is left
failing and the climb ends there; the caller holds the pid and is the one who can notice. A
declared one is recreated by Bootstrap on every client restart, so it fails again. Whether those
failures exhaust the host's budget depends on broker response times, the topology, and the host's
restart settings. OTP's default three-in-five can be exhausted; it does not guarantee indefinite
recovery. Configure the host's restart count and window for the desired escalation policy.

## Implementation Notes for Contributors

<code>Pulsar.Topology.Root</code> is the stable root of a logical resource and directly owns its
controller, companions, and partition workers. The stateful <code>Pulsar.Topology.Controller</code>
process owns discovery status, retry backoff, and polling, and builds the tree from what it
discovers; <code>Pulsar.Topology.Root</code> supplies the operations it performs.
<code>Pulsar.Topology</code> is everything asked of a resource from outside it: which level a pid is,
what a root owns, whether it is ready, and stopping it. It is what the Consumer, Producer and Reader
facades depend on, and Root reaches back into it for the supervision-tree mechanics they share. The stateless
<code>Pulsar.Topology.Resolver</code> performs broker metadata and owner lookups.
These modules remain behind the Consumer and Producer facades.

After a metadata lookup, the controller reconciles the root and remembers the resulting partition
count. A pass adds missing partition workers from highest index to lowest. Existing workers are not
replaced, workers that have been stopped are left alone, and a lower metadata result never removes
partitions.

Starting higher indexes first lets producer routing treat growth as one transition. Routing
uses the contiguous partition range beginning at zero, so a partial 4-to-6 expansion continues
to use modulus 4 until both new workers exist, then switches directly to modulus 6. Restarting
or stopped workers retain their slots and return an availability error instead of temporarily
moving the key to another partition.

A public name resolves through the client registry to the stable root. The facades classify a
pid from its OTP initial call, read partition identity from worker child ids, and traverse only
live consumer or producer workers. Processes may still disappear between those steps, so the
facades translate expected shutdown races into their documented error results.

Discovery and reconciliation logs report topology changes and failures. Their telemetry spans
use `[:pulsar, :topology, :discovery, ...]` and
`[:pulsar, :topology, :reconciliation, ...]`; resolver spans use
`[:pulsar, :topology, :resolver, ...]`. Metadata polling follows
`:partition_discovery_interval_ms`.

## Design Invariants

1. A consumer or producer cannot outlive the client context it depends on.
2. Each logical consumer or producer has one registered stable root, which persists while its
   workers restart or finish and is removed only through the resource lifecycle.
3. Partitions and worker pids stay behind the public facade.
4. Starting establishes ownership, not readiness.
5. Consumer and producer failures are isolated from each other.
6. Declared resources are restored automatically; owners restore runtime resources.
7. An abnormal worker exit means failure and is passed upward. A deliberate consumer callback
   completion exits normally from a transient worker and remains stopped.
8. Each logical resource configures one worker per topic partition directly under its root.
   Additional consumers on the same subscription are separately named resources.
