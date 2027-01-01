# Architecture

Pulsar's process tree follows the dependencies between a client, its broker connections,
and the consumers and producers that use them. The result is one ownership boundary per
Pulsar cluster and one stable process for each logical resource, even when that resource
spans several partitions and workers.

This guide explains those boundaries, what starts asynchronously, and what applications
can expect when part of the tree restarts.

<!-- Internal modules are excluded from ExDoc autolinking in mix.exs (skip_code_autolink_to). -->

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
| `Pulsar.Consumer` | Starts, stops, and controls logical consumers, of classic and Pulsar 5 scalable topics |
| `Pulsar.Producer` | Starts, stops, and publishes through logical producers |
| `Pulsar.Reader` | Provides stream-based reading through a temporary consumer |

Logical-resource operations use a registered name or the stable pid returned when a resource
starts, as documented by each function. The facades do not expose registry lookup, partition
counts, or worker enumeration. Those are topology details and can change while the
logical resource remains the same.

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
        │   │       └── partition supervisor(s)
        │   │           └── consumer worker (one per supervisor)
        │   └── Bootstrap
        └── producers
            ├── ProducerRegistry
            ├── ProducerSupervisor
            │   └── stable producer root(s)
            │       ├── topology controller
            │       └── partition supervisor(s)
            │           └── producer worker (one per supervisor)
            └── Bootstrap
```

Consumer and producer branches are siblings. A failure that rebuilds the consumer branch
does not take runtime producers down with it, and the reverse is also true. If the broker
infrastructure itself must be rebuilt, the resource subtree is later in the dependency
chain and is rebuilt as well. An individual broker connection loss normally affects the
workers using that connection rather than restarting every resource branch.

Each branch also has a `Pulsar.Client.Bootstrap` process. It registers declared resource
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

When a partition is created, its stable topology root assigns its worker a connection slot
round-robin and records it in the child specification of the partition's supervisor, which passes it
on to the worker's, so restarts at either level retain the assignment. A worker uses that numbered
slot in whichever broker pool owns its topic. If the slot is restarting, the worker waits for it
instead of silently moving to a sibling. Producer and consumer ids are scoped to a connection, and
commands are never checked out independently. Stateless metadata lookups use any live sibling
process; if its socket is disconnected, the operation fails fast and the existing metadata backoff
retries. The consumer and producer registries map application-facing names to stable topology roots;
internal partition supervisors, workers, and broker pools are not exposed as public resources.

#### Connection Telemetry

Both connection events use measurements `%{count: 1}` and include `:broker` (the connection name,
such as `"localhost:6650#2"`) and `:connection_slot` in metadata:

- `[:pulsar, :connection, :connected]` fires after each successful handshake, including reconnects.
  Metadata also contains the advertised `:max_message_size`.
- `[:pulsar, :connection, :frame_error]` fires when invalid framing forces the connection to be
  discarded. Metadata also contains `:reason`.

## Logical Resources and Stable Roots

Starting a consumer or producer creates one `Pulsar.Topology.Root` for its logical topic.
That is the pid returned to the caller, registered under its public name, and returned by
`Pulsar.Client.consumers/1` or `Pulsar.Client.producers/1`.

A non-partitioned topic has one worker, and a partitioned topic has one per partition. Each
worker runs under a plain supervisor of its own:

```text
producer topology root (:orders-producer)
├── topology controller
├── partition 0 supervisor
│   └── producer worker
└── partition 1 supervisor
    └── producer worker

consumer topology root (:orders-billing)
├── topology controller
├── partition 0 supervisor
│   └── consumer worker
└── partition 1 supervisor
    └── consumer worker
```

That supervisor is only a restart boundary: it gives the partition a restart budget of its own, so
worker restarts, even every partition losing its broker at once, are absorbed there, and only a
partition that gives up reaches the root's. For a producer, one worker per partition preserves one ordered send lane and one
sequence-id and batching domain. A consumer that needs several broker-side consumers on one
shared, key-shared, or failover subscription starts separately named resources with that
subscription; on an `:exclusive` one, the broker admits only the first. Adding partitions
changes the children below the root, but not the root itself. This is why names, stop
operations, client listings, and publishing target the logical resource instead of a particular
worker.

The stable root represents that logical resource across worker restarts and broker
reconnections. It remains registered and appears in client listings while operations report
that no workers are available, so the pid applications use to address the resource does not
change while its workers churn.

The client creates a random instance ID at startup. Default and dead letter producer names
sent to the broker use this ID as a suffix. Recreating a producer under the same client
reuses its broker name. Restarting the client creates a new instance ID. Explicit producer
names provide a stable broker identity across client restarts.

A producer worker's topic epoch lives as long as its child specification below the root. A
worker restarted by its supervisors asks for the topic with its predecessor's epoch, and one
the broker fenced off because a newer producer has had the topic since stays fenced off
without asking again. A producer that is stopped and started again, or whose root restarts,
asks for the topic as a new producer.

Consumer workers are `restart: :transient`: a callback can finish its worker with `:normal`,
`:shutdown`, or `{:shutdown, reason}` and leave it absent. Every supervisory boundary above
workers remains `:permanent`, so abnormal worker failures are restarted and can be passed upward.
Producer workers are permanent because they have no worker-level completion callback.

Each classic or queue worker owns its pending acknowledgements and flush timer.
On termination it tries to send pending entries before calling the callback's `terminate/2`.
When it handles broker loss or a broker-requested close, it discards them instead. A
replacement worker starts with an empty buffer and never sends acknowledgements from a
previous registration.

Stopping is the other half of that, and it happens at one level only. The `stop/2` of
`Pulsar.Consumer` and `Pulsar.Producer` takes the resource's root out of
whatever supervises it, which no restart type undoes, and OTP terminates everything below it. A
callback may finish its own consumer worker, but that intentionally does not remove the logical
consumer: sibling
workers and the stable root remain. A callback that wants the whole resource stopped forwards
the notification to a process that can call the facade.

Producer publishing resolves the logical root, selects a partition, and sends through
that partition's worker. The calling process encodes the options of its message, such as its key and
properties, and the worker adds what only it knows, such as the sequence id. Consumer workers
receive broker messages and invoke the configured `Pulsar.Consumer.Callback` in the worker process.

## Partitioned and Non-Partitioned Resources

Both shapes are the same resource to a caller. There is one stable root either way, and it is what
names, listings, `stop`, `await_ready` and publishing address. Each unit of work is one partition
worker, and stopping cascades identically. Internally, `Pulsar.Topology.partitions/1`
answers `{index, worker}` for both, with a non-partitioned topology reporting its worker at index
zero, so code routing over either shape needs no special case.

The differences all sit below that line.

**Identity.** A non-partitioned topic's supervisor has the child id `{:topic, :non_partitioned}`;
a partition's has `{:partition, index}`. Those ids are the tree's memory: reconciliation derives
the set of existing partitions from them with the pid wildcarded, which is how a stopped partition
reads as accounted for rather than missing.

**What a worker is told.** A partition worker is started with `:topic` set to its own partition and
`:base_topic` to the topic the resource was configured with, alongside its `:partition` index. A
non-partitioned worker has the two topics equal and `:partition` set to `nil`. A callback can tell
which partition it handles without inspecting the tree it lives in.

**How many workers.** A resource runs one worker for a non-partitioned topic and one per partition
for a partitioned one.

**Discovery.** Metadata answering zero partitions means non-partitioned, and discovery then stops
polling — there is nothing for the topology to grow into. A partitioned topology keeps checking on
`:partition_discovery_interval_ms`. Growth is one-way: partitioned topics do not shrink, so a lower
transient result never removes partitions. Scalable topics do, and are covered
[below](#scalable-topics).

**Mismatches are refused rather than reconciled.** A non-partitioned topology later told it has
partitions answers `{:error, {:incompatible_topology, :non_partitioned, count}}`, and a tree holding
both a non-partitioned topic and partitions answers `{:error, :inconsistent_topology}`. Neither
is repaired in place, because either would mean the topic changed identity underneath a running
resource.

## Scalable Topics

A queue consumer of a Pulsar 5 scalable topic (`topic://`), a `Pulsar.Consumer` with
`consumer_type: :queue`, is the same resource again, in the same consumer branch and registry: one stable
root, a controller, and below it one supervisor and worker per *segment* rather than per
partition. Each segment's supervisor has the child id `{:segment, id, created_at}`, and its
worker subscribes to the `segment://` topic backing it, with `:segment` set to the id and
`:base_topic` to the configured topic. The creation time is part of the id because a scalable
topic deleted and created again numbers its segments from zero: the same id is then another
segment. `Pulsar.Topology.partitions/1` answers each segment's worker at its id, so
readiness, listings and stopping need no special case.

What differs is how the controller learns the shape, and that the shape can shrink. A scalable
producer follows the layout as a queue consumer does. A stream consumer uses the layout watch only
to find the topic's controller broker, which assigns it segments.

### The Layout Watch

The layout is pushed rather than polled. The controller looks the topic up and opens a session on
the owning broker's connection, and the broker sends the segment layout over it at once and again
whenever a split or merge changes it. A session lives on its connection: when the connection is
lost, the broker process tells the controller rather than exiting it, and the controller opens a
new session with backoff. Its workers are unaffected unless they were on the same connection, in
which case they recover like any other worker. Reconnecting therefore spends no restart budget.
Applying a layout is idempotent, so one the broker repeats changes nothing. A layout older than the
last one the session applied is not applied. Pulsar 5.0.1 can deliver a session's first snapshot
after a newer update, and a topic created again starts its epochs over, so the controller cannot
tell which it is. It watches the topic again instead. The Java client applies every layout.

A layout the controller cannot apply stops the controller. A lookup the broker refuses, such as
for a missing topic that may not be created, is retried with backoff like any refusal. A session
that sends no layout in time is given up on and opened again, so that a lost lookup does not
strand the consumer.

### Queue Consumer Segments

Every well-formed segment in the layout is consumed, whatever its state, sealed ones included,
since a sealed segment can still hold messages the subscription has not read. The broker drops a
sealed segment from the layout once its retention period has passed, no subscription has anything
left in it, and none of its parents remain; with no retention configured, sealed segments are kept.
The controller then removes the segment's supervisor: terminated and its child spec deleted, so
that nothing reads it as a stopped segment afterwards. A segment added by a split or merge is
subscribed at the configured position like any other; where that leaves the cursor depends on the
broker, as [Initial Position](scalable_topics.md#initial-position) explains. Segment workers
subscribe without creating the topic, since one recreated after the broker deleted it would hide
that its messages are gone. A worker that finds its segment's topic gone, because the broker
deleted it before the layout dropping the segment arrived, stops normally rather than failing, and
stays stopped until that layout removes it. A drained sealed segment is not reported to the
callback as the end of a topic; the topic continues in the segments that replaced it.

### Stream Consumers

A stream consumer (`consumer_type: :stream`) uses a layout watch to discover the controller broker
and then registers there. The logical controller applies pushed assignments, including empty ones,
and keeps workers whose segment and bucket ranges are unchanged. An assignment can prescribe an
Exclusive subscription or a Key_Shared subscription with entry-bucket dispatch. The controller
reopens its registration after connection loss with the same name, leaving workers on healthy
broker connections in place.

A stream worker holds its segment only while it is assigned. A stream consumer's workers are
`Pulsar.Consumer.StreamWorker`s, not the `Pulsar.Consumer.Worker`s other consumers use. A
`Pulsar.Consumer.Worker` owns its partition or segment for as long as it exists. A stream worker
goes through four phases, and owns the transitions between them:

1. **Waiting.** A started or restarted worker has no subscription. It subscribes only once its
   controller tells it the segment is assigned. A worker that fails while draining is therefore
   never reattached in its old mode: its replacement is told the segment was revoked.
2. **Active.** It subscribes, Exclusive or bucket-shared Key_Shared as assigned, and delivers.
3. **Draining.** Told its segment was revoked, it stops delivering. It waits for the
   acknowledgements of what it delivered and their broker receipts, then closes its subscription.
4. **Released.** It ends its callback with `terminate/2` and the reason
   `{:shutdown, :segment_released}`, reports itself released and stays, idle, until its
   controller removes it. Removing it then waits on no callback cleanup.

The controller holds no handoff state. After every assignment it tells each live stream worker
whether the segment is assigned in the mode that worker was started in. It sends that status
again only when it changes. It monitors the workers it tells. When one exits, it finds the
replacement under the segment's supervisor and tells it too. A segment in a new mode starts once
its previous worker has been removed. A stopped child always means its callback completed it, because a
released worker stays alive until removed. A completed worker stays stopped while its segment
stays assigned in the same mode. An assignment in another mode starts a new worker, as a split
segment's successors do. A restarted controller rebuilds everything from the assignment, the
tree and the workers' replies. The controller can process further assignments and start other
assigned segments while a handoff is in progress, and readiness waits for every handoff to
finish.

When the scalable topic is deleted, the broker leaves the registration's session open but sends it
nothing more, even once the topic is created again. A stream worker that finds its segment's topic
gone therefore keeps subscribing with backoff, and reports each failure to the controller, which
registers again. The worker subscribes if the new assignment still holds its segment, and is
released otherwise. Only an active worker can report this, so a consumer with none when its topic
is deleted keeps the dead session until its connection closes. A worker whose callback completed
stays stopped if the topic created again assigns a segment with the same id, range and mode.

When a broker reports a conflict that can occur during handoff, the segment worker retries with
backoff and logs a sustained conflict. The broker uses the same response for a draining owner and
any other holder of that subscription. `await_ready/2` bounds how long the caller waits.

A consumer that stops deregisters after any registration still in flight is answered or times
out. The broker keeps a registration whose removal fails, for example while its metadata store is
unavailable, so the connection retries with backoff until the broker accepts it. It stops when
that connection closes or the controller moves to another broker. The broker evicts the
registration once its grace period passes in both cases.

A stream callback failure or a manual negative acknowledgement of a pending delivery exits the
worker abnormally. The broker connection closes the subscription and outstanding deliveries
can be replayed when a worker reattaches to the segment. A delivery that fails on every replay
can exhaust the segment's restart budget and eventually restart the client's consumer branch.

### Scalable Producers

A scalable `Pulsar.Producer` watches the layout as a queue consumer does. Its root has a
`Pulsar.Producer.Router` beside the controller, and a supervisor and worker for each active
segment, with the child id `{:segment, id, created_at}`, as a queue consumer's. Every send goes to
the router, which forwards it to a segment's worker: a key to the active segment whose range holds
its hash, a message without one to any active segment. The Java client's `ScalableTopicProducer`
routes through one object in the same way. A send and a change of layout are never concurrent, so
each send is routed by the layout in force when the router takes it.

The router keeps every send it forwards until the worker answers it, and relays the answer to the
caller, who waits on the router. A segment's worker owns a send's deadline and its pending limit,
as a partition's does. The router hands it the time it first took the send, so a send that moves
between segments keeps one deadline, and tells it whether the send is new. A send the router held,
or another worker handed back, was accepted already, and the worker takes it even over its limit.
The router answers, and bounds, only the sends it holds itself. A worker that goes down fails what it had not had answered, as a partition's worker
does. The router holds sends for its segment until its replacement is found under the segment's
supervisor. A segment's supervisor that restarts has a new pid, which the router asks the
controller for. `await_ready/2` waits for the router to know a worker for every active segment.

After every layout it applies, the controller starts a worker for each active segment that has
none, then tells the router the active segments and every other segment still in the tree. That
includes one the broker dropped from the layout while the watch was away, without the controller
seeing it sealed. The controller removes a producer's segment only once the router has finished
with it. The router
holds new sends for the range of each segment no longer active, and tells its worker that the
segment was sealed. The worker closes its producer on the segment. The broker answers the close
once its pending writes are done, and the connection forwards their receipts and errors ahead of
that answer, so the worker answers each, as it would have. It tries a close that times out
again, since those answers may still come. It leaves the rest unanswered, and tells the router it
has handed back. The router then sends those again to the segments that replaced it,
in the order it first took them, followed by what it held. Sends with the same key are routed
alike at any one moment, and what waited goes out in order, so a key's messages keep the order
the router took them in.

The router then tells the controller, which removes the sealed segment. The router can route to
a new segment as soon as its worker starts. The worker holds those sends until it first
registers, and only then numbers them: the broker's answer says which sequence id comes next,
which a worker restarted under the same producer name cannot know before. A sealed segment's
worker that registers finds the segment terminated and waits to be told. A router that restarts is sent the layout again: it tells every
sealed segment in the tree to hand back, so that each is removed. The sends it was holding are
lost with it, and their callers are answered `{:error, {:producer_died, reason}}`.

### Regular Topics and Migration

A queue consumer of a regular topic is the same resource as one of a scalable topic. The broker
presents the topic as one *legacy segment* per partition, or one for a non-partitioned topic, whose
worker subscribes to the `persistent://` topic it wraps. Until the topic is migrated, these legacy
segments are active, and the broker makes them up at every lookup, giving them the lookup's time as
their creation time. Their child id carries a hash of the wrapped topic in its place, so a new
session keeps their workers, while a topic created again with another shape replaces them. Such a
worker reads its topic as a classic consumer would: it creates it if `:force_create_topic` allows,
and waits for it if it is missing. A migration seals the legacy segments, which gives them a
creation time of their own, and so starts their workers again as those of sealed segments, which
neither create their topic nor wait for it once it is gone. The migration's reconciliation
therefore reports the legacy segments as both removed and added. A worker started again this way
keeps the seek latch of the one it replaces, since it reads the same topic.

The end of an active legacy segment's topic is not reported to the callback: a migration
terminates it, and the end can reach its worker before the layout that seals the segment does.

A producer of a regular topic given `producer_type: :scalable` is the same resource as a scalable
producer, with a worker on each legacy segment, as a queue consumer of one has. The range the
broker gives a legacy segment does not say which keys a classic producer sent it, so the controller
tells the router one as `{:partition, index}` rather than by its range. While every active segment
is one, the router sends a key to the partition that a classic producer's default routing picks:
the key's 31-bit Murmur3 hash modulo the partition count. A migration seals them all at once, and
the router holds every key until each has handed back, as at a split. Their workers mark their
producers as managed by the scalable path, as a queue consumer's workers mark their subscriptions,
and keep the first message's key on a batch, as a classic producer does, where a segment's batch
carries none.

Once a layout of a regular topic has a segment of its own, the controller of a queue consumer or
producer watches the topic by its scalable name, since the broker deletes the regular topic, and
what was granted on it, once it is drained.

## Startup Is Asynchronous

Starting a client or resource establishes ownership; it is not a readiness check. Resource
startup proceeds in stages:

1. The client starts its registries and supervisors.
2. A consumer or producer registers its stable topology root.
3. `Pulsar.Topology.Controller` asks `Pulsar.Topology.Resolver` for partition metadata,
   or for a scalable topic opens a session for its segment layout.
4. The topology creates the required partitions or segments and their workers.
5. Workers resolve the topic broker and register or subscribe.

The public `start` call returns after step 2. This keeps broker availability and metadata
lookups out of the host application's startup path, but it means operations can observe the
resource between registration and readiness.

For example, publishing by name can return `{:error, :not_found}` before a declared
producer has been registered, and `{:error, :not_ready}` while its topology is initializing.
Applications that publish during startup or from a consumer callback should handle both.
Given a positive, finite `:timeout`, `Pulsar.Producer.send/3` waits in the calling process for a
worker to take the message, retrying only what was refused as not ready, and never sends again a
message that a worker or router has taken.
The `await_ready/2` of `Pulsar.Consumer` and `Pulsar.Producer` provides a
bounded wait for initial topology construction and worker initialization when an application
needs a startup barrier. This readiness is a snapshot: broker availability and worker restarts
can still affect the following operation.

Metadata failures are retried with backoff by the controller for as long as they last: see
[Error Propagation](#error-propagation). Resolver also finds the topic owner when workers connect. Once a
partitioned topology is ready, the controller periodically checks for newly added partitions and
adds the missing partitions without replacing the existing ones. Partitioned topics do not shrink,
so a lower transient metadata result does not remove partitions.

A partition that has been stopped is never rebuilt. Its `:undefined` slot is what the controller
reads to know the partition is accounted for. A normally finished transient consumer worker is
likewise left absent under its still-running supervisor. Setting `:partition_discovery_interval_ms`
to `false` disables later metadata checks; initial discovery still runs.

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

Stopping either kind through the `stop/2` of its module asks its owning supervisor to remove it.
The same API also handles a resource started directly, so callers do not need to know which
supervisor owns the root.

## Failure and Recovery

Recovery happens at the narrowest useful boundary:

- An unexpected worker failure is restarted by its partition's supervisor.
- A broker connection loss restarts the consumer workers that depended on it while the client
  remains available. Their state lives in the broker, which redelivers what they had not
  acknowledged.
- A producer worker that loses its broker registers again in place: through a connection loss, a
  connection that reconnects, a broker that closes it, as a topic unload does, or a broker that
  fails to store what it sent, as the Java client treats one. What it sent
  and has not had acknowledged exists only in the client, so it keeps those sends and takes new
  ones meanwhile, unless it has not been ready yet. Once ready, it sends again what it had sent,
  under the same sequence ids, then what it took meanwhile, numbered after what the broker has
  stored under its name. No restart budget is spent. Its sends wait meanwhile, each until its
  `:send_timeout`.
- A broker that refuses to subscribe or register a worker, whatever its reason, is asked again
  with backoff for as long as it refuses, without a restart. See
  [Error Propagation](#error-propagation).
- A worker that is *finished* rather than failed is stopped, which costs no restart.
- A consumer branch failure is isolated from the producer branch, and vice versa.
- A client or branch restart recreates declared resources; runtime resources remain the
  responsibility of their caller.

Registry and broker lookups also account for these restart windows. Public operations return
their documented error tuples when a client, branch, registry, broker, or worker is missing
instead of making the caller exit because an internal process is temporarily unavailable.

## Error Propagation

Two kinds of failure are handled differently.

**A broker refusing to start something is retried, never escalated.** A worker that cannot
subscribe or register, and a controller that cannot discover its topic, try again after
`Pulsar.Backoff`, waiting about 30 seconds at most between attempts, for as long as the refusal lasts.
They warn once it has outlasted a broker restarting or handing a topic over. An outage and a
misconfiguration are treated alike: a missing topic with `:force_create_topic` off, a denied
authorization, an incompatible schema, an `:exclusive` subscription or producer held elsewhere. Retrying is
all the client can do about either. A misconfiguration is fixed outside the application, and
restarting into it would only load the broker. Meanwhile a resource that has not started stays
registered and not ready, so `await_ready/2` times out, and the log says why. A consumer that
starts at `:start_message_id` or `:start_timestamp` subscribes again the same way when the broker
refuses its seek or the subscribe that follows it.

**A crash is a failure, and is allowed to travel.** That is any other abnormal exit: a callback
that raises, or a fault in this library, including a resolver that fails rather than answering. A
transient consumer worker may finish normally and stay absent without spending a restart. Every
abnormal worker exit, and every exit of a permanent boundary above it, participates in
supervision.

It travels one level at a time, and each level has a budget:

| Level | Absorbs | Budget |
| --- | --- | --- |
| partition supervisor | worker exits | `:worker_restart_intensity` |
| root | partitions that gave up | `:resource_restart_intensity` |
| client branch | resources that gave up | `:resource_restart_intensity` |
| client | branches that gave up | OTP's default |

A worker that crashes is restarted in place. A partition whose worker keeps crashing exhausts the
worker budget and its supervisor exits. A resource whose partitions keep giving up exhausts the
resource budget and its root exits. A client whose resources keep giving up runs out in turn, and
the failure arrives at whatever supervises the client, which decides whether it travels further.

A broker dropping every worker at once does not exhaust the worker budget. Each partition has a
budget of its own, so losing a connection costs each partition one restart however many partitions
the resource has, and only partitions that genuinely gave up reach the root's budget. Both budgets
are OTP's own by default, and both are configured on `Pulsar.Client`.

Stopping contributes to none of this. A resource stopped through the facade is
terminated by its parent, so it costs no restart and escalates nothing. A consumer callback's
normal or shutdown exit likewise costs no restart because that worker is transient.

What carries restart exhaustion up is that every level *above workers* is a `:permanent` child. A
supervisor that spends its budget exits `:shutdown`, which normally reads as an orderly stop; it
travels because `:permanent` restarts a child whatever its reason, so the level above puts it back,
watches it fail again, and spends its own budget in turn. Making a partition supervisor or higher
boundary `:transient` would stop the climb there: restart exhaustion's `:shutdown` would not be
restarted.

Escalation reaches the client, and the client owns every consumer and producer on it, so a
resource that keeps crashing takes its siblings with it. The branch budget counts resources, not
causes: resources that crash for one reason each spend a restart, so more of them than its
`:max_restarts` restart the branch, and every consumer on the client with it. Put such a set on a
client of its own when its siblings should not share its failures.

Whether it travels past the client is the host's to decide. A resource started at runtime is not
put back once the branch is rebuilt, so the climb ends there; the caller holds the pid and is the
one who can notice. A declared one is recreated by Bootstrap on every client restart, and crashes
again while its fault lasts.

## Implementation Notes for Contributors

The `Pulsar.Topology.Root` is the stable root of a logical resource, and starts a plain
supervisor for each partition's worker. The stateful `Pulsar.Topology.Controller` process
owns discovery status, retry backoff, and polling, and builds the tree from what it
discovers; `Pulsar.Topology.Root` supplies the operations it performs. How the tree
follows the topic is a strategy the controller chooses when it starts, one module each,
behind `Pulsar.Topology.Controller.Strategy` and named after the resources that use
it: `Classic` polls partition metadata for classic consumers and producers,
`QueueConsumer` and `ScalableProducer` follow the segment layout of a scalable or
regular topic, and `StreamConsumer` follows the assignments of the topic's
controller broker. The controller keeps what they share: the discovery loop, its backoff, and
the layout watch's session. A strategy keeps its own state in a field of its own, and changes the
tree only from its callbacks, so the controller stays the one process that changes
it. `Pulsar.Topology` is everything asked of a resource from outside it: which level a
pid is, what a root owns, whether it is ready, and stopping it. It is what the Consumer, Producer
and Reader facades depend on, and Root reaches back into it for the supervision-tree mechanics they
share. The stateless `Pulsar.Topology.Resolver` performs broker metadata and owner
lookups. These modules remain behind the Consumer and Producer facades.

For a queue consumer of a scalable topic the controller applies each pushed layout
with `Pulsar.Topology.Root.reconcile_segments/3`, which starts the segments that are
missing and removes the ones no longer in the layout. A producer and a stream consumer only start
segments when they apply a layout or an assignment, and remove each one once its worker is done with
it. `Pulsar.Broker` routes a session's updates by its session id and closes the session
for a watcher that exits.

After a metadata lookup, the controller reconciles the root and remembers the resulting partition
count. A pass adds missing partitions in order. Existing partitions are not
replaced, partitions that have been stopped are left alone, and a lower metadata result never
removes partitions.

The controller tells a producer the partition count only once every partition is in the tree, so a
partial 4-to-6 expansion continues to use modulus 4, then switches directly to modulus 6. A
partition whose worker is restarting or stopped keeps its place, and a send to it answers
`{:error, :not_ready}` instead of temporarily moving the key to another partition.

A send calls no supervisor. A producer's root owns a table with the pid of each partition's worker,
or of a scalable producer's router. The supervisor that starts one enters it, over the entry its
predecessor had, and the table goes with the root. The root registers the table with its name, so a
send by name finds both at once. A send by pid asks the root for the table, and so waits for it to be
scheduled.

A public name resolves through the client registry to the stable root. The facades classify a
pid from its OTP initial call, read partition identity from the root's child ids, and traverse only
live consumer or producer workers. Processes may still disappear between those steps, so the
facades translate expected shutdown races into their documented error results.

Discovery and reconciliation logs report topology changes and failures. Their telemetry spans
use `[:pulsar, :topology, :discovery, ...]` and
`[:pulsar, :topology, :reconciliation, ...]`; resolver spans use
`[:pulsar, :topology, :resolver, ...]`. Metadata polling follows
`:partition_discovery_interval_ms`. For a scalable topic, a discovery span covers opening the
session and succeeds once it is open, before its first layout arrives. Every layout a queue
consumer or a producer applies is a reconciliation span with `:epoch` and
`:desired_segment_count`, whose stop event adds `:added_segments` and `:removed_segments`, and
`:segment_count` for a queue consumer. A stream consumer reports each pass over its assignment
the same way, with the epoch of the assignment it holds: one for each assignment, and one each
time a worker stops or releases its segment. A producer and a stream consumer keep a segment that
leaves their layout or assignment until its worker is done with it, and report its removal then,
as a span of its own. A reconciliation that changes the tree is logged at `:info`, and one that
changes nothing at `:debug`. The controller logs `Topology for <topic> is ready` each time its
status for a resource changes to ready, as `Pulsar.Topology.await_ready/2` sees it. The
resolver's
`[:pulsar, :topology, :resolver, :watch_scalable_topic, ...]` span covers the lookup and the
session request.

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
8. Each logical resource has one worker per topic partition, or per segment it consumes on a scalable topic,
   each under a supervisor of its own that is its restart boundary. Additional consumers on the
   same subscription are separately named resources.
