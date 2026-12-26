# Scalable Topics

## What is a Scalable Topic?

[Scalable topics](https://pulsar.apache.org/docs/next/concepts-scalable-topics/), named
`topic://tenant/namespace/name`, are the headline feature of
[Apache Pulsar 5.0](https://pulsar.apache.org/blog/2026/10/05/announcing-apache-pulsar-5-0/).
Instead of a fixed set of partitions, a scalable topic is divided into **segments**, each owning a
range of key hashes. The broker can split a busy segment in two or merge quiet neighbours into one
while producers and consumers keep running. A split or merge **seals** the segments it replaces:
they take no new messages, but keep the ones already published until every subscription has read
them.

Pulsar reads them through three kinds of consumer, described in its
[consumer model](https://pulsar.apache.org/docs/next/concepts-scalable-topics/#consumer-model).
This client provides two of them, and a producer:

- A **queue consumer**, `consumer_type: :queue`, spreads messages across its consumers with no
  ordering, and acknowledges each one
- A **stream consumer**, `consumer_type: :stream`, delivers each key's messages in order, and
  acknowledges cumulatively
- A **scalable producer**, `producer_type: :scalable`, publishes to them

Each is an ordinary `Pulsar.Consumer` or `Pulsar.Producer`: started, named, declared and stopped
like any other. This client has no checkpoint consumer yet, and `Pulsar.Reader` does not support
scalable topics yet.

## How Scalable Topics Work

### Producing

A producer is classic unless told, and a classic one refuses a scalable topic:

```elixir
{:ok, _producer} =
  Pulsar.Producer.start("topic://public/default/orders", name: :orders, producer_type: :scalable)

:ok = Pulsar.Producer.await_ready(:orders)
{:ok, _message_id} = Pulsar.Producer.send(:orders, "payload", partition_key: "customer-42")
```

It keeps a producer on each active segment, named after its own, as in `orders-segment-3`. A
message with a `:partition_key` goes to the segment whose range holds the key's hash: the high 16
bits of its 32-bit Murmur3 hash, as the Java client computes it, so producers of either client
send a key to the same segment. A message without a key goes to any active segment.

Until the producer has the topic's first layout, `Pulsar.Producer.await/2` answers its sends
`{:error, :not_ready}`, rather than `send_async/3` itself. `Pulsar.Producer.send/3` with a positive,
finite `:timeout` waits for the layout. `Pulsar.Producer.await_ready/2` also waits for a producer
registered on every active segment.

### Consuming as a Queue

Each message is delivered to one consumer on the subscription and acknowledged individually.
Messages are not delivered in order, not even for one key: use a queue consumer where each
message can be handled on its own. A negatively acknowledged message is redelivered after
`:redelivery_interval`, when it is set, and a queue consumer takes a dead letter policy: see the
[acknowledgement and redelivery guide](acknowledgements.md) and
[Dead Letter Policies](dead_letter_policies.md#scalable-topics).

```elixir
{Pulsar.Client,
 host: "pulsar://localhost:6650",
 consumers: [
   [
     topic: "topic://public/default/orders",
     consumer_type: :queue,
     subscription_name: "order-service",
     callback_module: MyApp.OrderHandler
   ]
 ]}
```

At runtime, `Pulsar.Consumer.start/1` adds one to a running client. Start several separately
named queue consumers with the same subscription to spread the load across them.

A queue consumer runs one process per segment in the topic's layout, sealed ones included, since
a sealed segment can still hold messages the subscription has not read. A callback sees which
segment its process consumes in the context `init/2` receives:

- `:topic` is the `segment://` topic backing it, or the `persistent://` topic a legacy segment
  wraps
- `:segment` is its id
- `:base_topic` is the name the consumer was configured with

Segment ids are not stable the way partition indexes are, since every split and merge creates new
ones.

### Consuming as a Stream

Use a stream consumer when messages for a key must reach the callback in order:

```elixir
{:ok, consumer} =
  Pulsar.Consumer.start("topic://public/default/orders", "billing", MyApp.OrderHandler,
    consumer_type: :stream,
    name: :billing,
    initial_position: :earliest
  )

:ok = Pulsar.Consumer.await_ready(consumer)
```

Start separately named stream consumers on the same subscription to distribute work. The topic's
controller broker gives each one an **assignment**: whole segments, or a share of a segment by
key bucket. Clients must be able to reach the controller broker's advertised address. A consumer
runs one process per assigned segment, so callbacks on separate segments can be interleaved.
`Pulsar.Consumer.await_ready/2` waits for the current assignment, including the drain of any
segment taken away. Once those drains finish, an assignment with no segments is ready too.

Acknowledgements are cumulative **within the process that delivered the message**:

- A callback's `{:ok, state}` acknowledges every earlier delivery of that process, and leaves the
  other processes' cursors alone
- To defer it, return `{:noreply, state}` and call `Pulsar.Consumer.ack/2` with the delivering
  process's pid and the message id once processing is complete
- A process that shares a segment by key bucket acknowledges each message it received
  individually, in delivery order

A callback that returns `{:error, reason, state}` stops its process before another message can
reach that callback, and `Pulsar.Consumer.nack/2` does the same for a deferred delivery that is
still pending. When the segment is attached again, the broker can replay what was not acknowledged,
including an earlier part of the failed message's batch if batch-index acknowledgements are
disabled. A delivery that fails on every replay can exhaust the segment's restart budget, and
eventually restart the client's consumer branch.

Closing a stream consumer leaves what it did not acknowledge for redelivery.

## Splits, Merges and Rebalances

The broker splits and merges segments by itself as load changes, and an administrator can [split or
merge
them](https://pulsar.apache.org/docs/next/admin-api-scalable-topics/#split-and-merge-segments) by
hand. Neither needs anything from the application.

### Producers

A split or merge needs nothing from the caller, and a key's messages keep their order across it.
The producer holds the sends for a sealed segment's range, and sends what the broker had not
stored to the segments that replaced it, in the order it took them. A caller is answered as for
any other send: once a segment stores the message, or with `{:error, :send_timeout}` once
`:send_timeout` has passed since the producer took it, however it moved between segments.

Each segment's producer counts its own sends against `:max_pending_messages`, as a partition's
does, and so do the sends waiting for a segment. A new send that would wait over the limit is
refused with `{:error, :producer_queue_full}`. A send already taken is never refused for want of
room: a segment takes the sends moved to it even over its limit, and refuses new sends until it
is back under it.

A send whose receipt is lost with its connection, just as its segment is sealed, is sent again to
the segment that replaced it. It can then be stored twice, as a send sent again after any
reconnect can be without deduplication: a segment's deduplication does not reach the segments
that replace it.

### Queue Consumers

A queue consumer follows the layout as it changes:

- A split or merge starts processes for the segments it creates
- A sealed segment keeps its process until the broker removes the segment from the layout, once
  the topic's retention period has passed and no subscription has anything left to read from
  it. With no retention configured, sealed segments are kept: see
  [Retention across layout changes](https://pulsar.apache.org/docs/next/concepts-scalable-topics/#retention-across-layout-changes)
- A drained sealed segment is not reported through
  `c:Pulsar.Consumer.Callback.reached_end_of_topic/1`: the topic continues in the segments that
  replaced it

`Pulsar.Consumer.await_ready/2` waits for a process on every segment in the current layout.

### Stream Consumers

When a rebalance takes a segment from a stream consumer, or changes how it is shared, the
consumer's process stops dispatching new messages and waits for what it delivered to be
acknowledged before it lets the segment go. An application that holds an acknowledgement also holds
that handoff. The consumer taking the segment over retries with backoff while the broker reports it
still held, and logs the broker's reason if that lasts. `Pulsar.Consumer.await_ready/2` waits for
every handoff to finish, and returns `{:error, :timeout}` when the caller's wait expires.

## Initial Position

`:initial_position` only decides where the subscription starts on segments it has no cursor on
yet. A subscription resumes from its cursor on every segment that has one, including the segments
a split or merge creates: the broker creates the subscription on them, at their start, before they
take any message, whether or not a consumer of it is running. This requires Pulsar 5.0.2 or later,
which has the [broker fix for successor cursors](https://github.com/apache/pulsar/pull/27688). On an
earlier broker, a successor without a cursor starts at the tail with `:latest` and at the beginning
with `:earliest`.

`:start_timestamp` is a seek, as on any other topic: each segment's consumer moves the
subscription's cursor on that segment to the given publish time the first time it subscribes. A
consumer that restarts resumes from the segment's cursor, without seeking again.

## Topic Creation

As for other topics, `:force_create_topic` (default `true`) lets the broker create a scalable
topic that does not exist yet, if its auto-creation policy allows it. A queue consumer asks again
every time it opens a new session, after a reconnect for instance, so with the default a scalable
topic deleted while one runs is created again. With `force_create_topic: false`, a consumer of a
missing topic waits for it, asking again with backoff as for any refusal: see
[Error Propagation](architecture.md#error-propagation).

A stream consumer registers again when a worker finds the topic of its segment missing, so the
same holds when its topic is deleted while it consumes one. It consumes the topic once it is
created again, which can take up to a minute after a long absence. Until then `await_ready/2` times
out. The new topic has a new subscription, which starts at `:initial_position`: with the default,
`:latest`, the consumer skips what was published before it subscribed. A stream consumer with no
running worker when its topic is deleted, because it was assigned no segment or its callbacks
completed, does not notice, and has to be restarted.

## Migrating Regular Topics

Pulsar can [migrate a regular
topic](https://pulsar.apache.org/docs/next/admin-api-scalable-topics/#migrate-a-regular-topic),
partitioned or not, into a scalable one in place, keeping its messages and its subscriptions'
cursors:

```bash
pulsar-admin scalable-topics migrate tenant/namespace/orders
```

`non-persistent://` topics cannot be migrated.

### Before the Migration

Clients move to the scalable path first, while the topic is still regular. Give the whole regular
topic, `persistent://` or without a scheme, to a queue consumer with `consumer_type: :queue`, and
to a producer with `producer_type: :scalable`. A partition's name is refused. A consumer or
producer without a type stays classic, and nothing changes for it. A stream consumer cannot move
first: the broker serves stream consumers only on scalable topics, so `consumer_type: :stream`
refuses a regular topic.

Until the migration, the broker presents the topic as one **legacy segment** per partition, or one
for a non-partitioned topic, each wrapping its `persistent://` topic. A queue consumer or scalable
producer runs one process per legacy segment, which subscribes to or publishes on that topic as a
classic consumer or producer would:

- The broker refuses the migration while a classic consumer or producer is attached. Queue
  consumers and scalable producers mark their subscriptions and producers as managed by the
  scalable path, so they do not hold it up
- `:force_create_topic` creates a missing regular topic as a non-partitioned one, as for a classic
  consumer. With `force_create_topic: false`, a consumer of a missing topic waits for it. A
  producer publishes to a missing topic, which the broker creates as a non-partitioned one where
  it allows, and waits for it where it does not. A classic producer would have the broker create
  it with the namespace's default topic type, which can be partitioned
- The producer sends a key to the partition a classic producer would, by its default
  `:murmur3_32` hashing scheme, so a key keeps its partition when a producer turns scalable. A
  message without a key goes to any partition
- With `:batch_enabled`, a producer batches as on a scalable topic, each partition being one
  entry bucket, and a batch keeps its first message's key, as a classic producer's does
- A classic and a queue consumer of the same topic and subscription would both default to the
  name `"<topic>-<subscription_name>"`: give one of them a `:name`

### During the Migration

The migration seals the legacy segments and adds active segments that take what is published from
then on:

- A queue consumer starts processes for the new segments, and starts the legacy segments'
  processes again, as those of sealed segments, to deliver what their topics still hold. A
  message delivered but not acknowledged before the migration is delivered again. The restarted
  processes do not seek to `:start_timestamp` again, and one whose callback had stopped it starts
  again too. Messages are not delivered in order, before or after the migration, as with any
  queue consumer
- The producer holds every send with a key until each partition's process has handed back what
  the broker had not stored, as at a split, so a key's messages keep their order. From then on it
  sends a key to the new segment whose range holds its hash

### After the Migration

Configure consumers and producers with the topic's `topic://` name. A running one follows the
topic to its scalable name by itself, but one started again, after a deploy for instance, looks it
up by the name it is given, and the broker deletes the regular topic, with what was granted on
it, once it is drained.

A stream consumer started on the `topic://` name delivers what the legacy segments hold first, and
nothing from the new segments until every message delivered from every legacy segment is
acknowledged. Each new segment takes keys from every partition, so a key's messages keep their
order across the migration.

As of Pulsar 5.0.2, the migration does not create the subscription on the new segments, even when
it exists on the regular topic, and a consumer creates it only when it starts on them. With
`initial_position: :latest`, the subscription then starts at their tail and skips what was
published to them before. Where the broker does not create subscriptions automatically, a queue
consumer cannot subscribe to the new segments until an administrator creates the subscription on
the migrated topic. Start stream consumers with `initial_position: :earliest`, and keep a
retention period that covers the drain of the legacy segments: until the subscription exists on
the new segments, nothing holds their messages for it.

### Limitations

- Partitions added to the topic before the migration are not consumed or published to until the
  consumer or producer opens a new session with the broker, after a reconnect for instance, or the
  migration wraps them. Until then, a producer sends a key to a partition by the number of
  partitions it knows of. Once it knows of more, a key can move to another partition, as with a
  classic producer, and its messages sent around then can be stored out of order
- A queue consumer never reports the end of a terminated regular topic to
  `c:Pulsar.Consumer.Callback.reached_end_of_topic/1`, since a migration terminates the topic's
  partitions too. For the same reason, a scalable producer holds a send that a terminated regular
  topic refuses, and answers it `{:error, :send_timeout}` once `:send_timeout` has passed, where a
  classic producer fails it at once

## Configuration Options

### Producer Configuration

```elixir
{Pulsar.Client,
 host: "pulsar://localhost:6650",
 producers: [
   [topic: "topic://public/default/orders",
    name: :orders,
    producer_type: :scalable,          # Required for a topic:// topic
    batch_enabled: true]               # Batches by entry bucket
 ]}
```

#### Configuration Details

- **`producer_type`**: `:scalable` for a `topic://` topic, or to move a regular topic's producer
  to the scalable path before a migration. The default, `:classic`, refuses a `topic://` topic.

- **`batch_enabled`**: Batches each segment's messages by
  [**entry bucket**](https://pulsar.apache.org/docs/next/concepts-scalable-topics/#entry-buckets-and-consumer-parallelism),
  as PIP-486 has producers do. A segment is divided into entry buckets, ranges of the low 16 bits
  of a key's Murmur3 hash, and a stream consumer sharing a segment is assigned buckets rather than
  keys. Each batch holds messages of one bucket, so the broker can dispatch it whole to the
  consumer that owns that bucket. A message without a key is in the first bucket. A key's messages
  stay in order within a batch, but a flushed batch is published one bucket at a time, so messages
  with keys in different buckets can be published in another order than they were sent. A delayed
  message is never batched, and the broker places one without a key by its producer and sequence
  id.

- **Refused**: a `:batch_builder` other than `:default` with batching on, since a scalable
  producer always batches by bucket; `:chunking_enabled`, since the chunks of a message without a
  key would fall in different buckets; a `:hashing_scheme` other than the default, since keys are
  routed by the segment hash; and every `:access_mode` but `:shared`. A `segment://` topic is
  refused: publish to the scalable topic it belongs to.

### Consumer Configuration

```elixir
{Pulsar.Client,
 host: "pulsar://localhost:6650",
 consumers: [
   [topic: "topic://public/default/orders",
    consumer_type: :stream,            # Required for a topic:// topic: :queue or :stream
    subscription_name: "billing",
    callback_module: MyApp.OrderHandler,
    initial_position: :earliest]       # Where to start on segments with no cursor yet
 ]}
```

#### Configuration Details

- **`consumer_type`**: `:queue` or `:stream` for a `topic://` topic; the default, `:classic`,
  refuses one. A queue consumer also takes a regular topic, to move it to the scalable path before
  a migration. Every type refuses the `segment://` topics behind a scalable topic.

- **Decided by the type**: queue and stream consumers take the `Pulsar.Consumer` options that mean
  the same for them, and decide the others themselves: see
  [Consumer types](Pulsar.Consumer.html#module-consumer-types). A queue consumer always reads on a
  shared, durable subscription and acknowledges each message individually. A stream consumer
  reads its assignment on a durable subscription and acknowledges cumulatively.

- **Refused**: `:start_message_id` by both, since a message id names a position in one segment
  only. A stream consumer also refuses `:start_timestamp`, `:redelivery_interval` and
  `:dead_letter_policy`, which could rewind, reorder or skip messages of an ordered stream.

Consumers of every type share one registry on their client, so names are unique across them, and
`Pulsar.Client.consumers/1` lists them all.

## Example: Keyed Orders on a Scalable Topic

A stream consumer receives each customer's orders in the order they were sent. [Create the
topic](https://pulsar.apache.org/docs/next/admin-api-scalable-topics/#create-a-scalable-topic)
first, with two segments:

```bash
pulsar-admin scalable-topics create --segments 2 topic://public/default/orders
```

Then run against a broker on `localhost:6650`:

```elixir
Mix.install([:pulsar_elixir])

defmodule Billing do
  use Pulsar.Consumer.Callback

  def handle_message(%Pulsar.Message{payload: payload} = message, state) do
    IO.puts("#{Pulsar.Message.key(message)}: #{payload}")
    {:ok, state}
  end
end

{:ok, _client} = Pulsar.Client.start_link(host: "pulsar://localhost:6650")

topic = "topic://public/default/orders"

{:ok, billing} =
  Pulsar.Consumer.start(topic, "billing", Billing,
    consumer_type: :stream,
    initial_position: :earliest
  )

{:ok, orders} = Pulsar.Producer.start(topic, producer_type: :scalable)

:ok = Pulsar.Consumer.await_ready(billing)
:ok = Pulsar.Producer.await_ready(orders)

for n <- 1..3, customer <- ["alice", "bob", "carol"] do
  {:ok, _id} = Pulsar.Producer.send(orders, "order #{n}", partition_key: customer)
end

Process.sleep(2_000)
```

Customers can interleave, since their keys may fall in different segments, but each one's orders
arrive in order:

```
bob: order 1
alice: order 1
carol: order 1
bob: order 2
alice: order 2
bob: order 3
carol: order 2
alice: order 3
carol: order 3
```

Split a segment while it runs, and each key's order still holds:

```bash
pulsar-admin scalable-topics split-segment --segment-id 0 topic://public/default/orders
```

## Telemetry Events

Each segment's process emits the events a partition's does. `:topic` is the segment's topic, and
`:base_topic`, where an event carries it, the name the consumer or producer was configured with,
so one set of events both aggregates over the topic and breaks down by segment. `:partition` is
`nil`, and a consumer's events that carry `:topic` also carry `:segment`, the segment's id.

A stream consumer's process also emits `[:pulsar, :consumer, :segment, :draining]` when its
segment is taken away, with `pending`, the deliveries it waits on, as a measurement.

The controller reports how it follows the topic as topology spans. Their stop events carry
`:topic`, `:client` and `:success`, and `:error` when the attempt failed:

| Event | Metadata | When |
| --- | --- | --- |
| `[:pulsar, :topology, :discovery, :stop]` | | An attempt to open the session that pushes the layout ended. It succeeds once the session is open, before its first layout arrives |
| `[:pulsar, :topology, :reconciliation, :stop]` | `epoch`, `desired_segment_count`, `added_segments`, `removed_segments` | A layout or assignment was applied |
| `[:pulsar, :topology, :reconciliation, :stop]` | `added_segments`, `removed_segments` | A segment's process finished with a segment that left the layout or assignment |

A successful reconciliation carries the segments it changed; a failed one carries `:error`
instead. A queue consumer's reconciliation also carries `segment_count`. A stream consumer also
reconciles each time one of its processes stops or releases its segment, with the epoch of the
assignment it holds. A producer and a stream consumer keep a segment that leaves their layout or
assignment until its process is done with it, and report its removal then, as a span of its own.
A reconciliation that changes the processes is logged at `:info`, and one that changes nothing at
`:debug`. See [the architecture guide](architecture.md) for the rest of the topology's events.
