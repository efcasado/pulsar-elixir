# Scalable Topics

Pulsar 5 adds scalable topics, named `topic://tenant/namespace/name`. Instead of a fixed set of
partitions, a scalable topic is divided into segments, each owning a range of key hashes. The
broker can split a busy segment in two or merge quiet neighbours into one while producers and
consumers keep running. A split or merge seals the segments it replaces: they take no new
messages, but keep the ones already published until every subscription has read them.

Pulsar 5 consumes them through three kinds of consumer, described in its
[consumer model](https://pulsar.apache.org/docs/next/concepts-scalable-topics/#consumer-model): queue,
stream and checkpoint consumers. This client provides queue and stream consumers, as a
`Pulsar.Consumer` with `consumer_type: :queue` or `consumer_type: :stream`. `Pulsar.Producer`
publishes to them: see [Producing](#producing).

## Requirements

A Pulsar 5 broker with scalable topics enabled (`scalableTopicsEnabled`, on by default). On an
older broker, or one with scalable topics turned off, a scalable consumer or producer cannot
run.

## Producing

A scalable topic is published to by a scalable producer, which is chosen with
`producer_type: :scalable`, as a consumer's type is. A producer is classic unless told, and a
classic one refuses a scalable topic:

    {:ok, producer} =
      Pulsar.Producer.start("topic://public/default/orders", name: :orders, producer_type: :scalable)
    {:ok, message_id} = Pulsar.Producer.send(:orders, "payload", partition_key: "customer-42")

It keeps a producer on each active segment, named after its own, as in `orders-segment-3`. A
message with a `:partition_key` goes to the segment whose range holds the key's hash, the high 16
bits of its 32-bit Murmur3 hash, as the Java client computes it, so producers of either client
send a key to the same segment. A message without a key goes to any active segment.

A split or merge needs nothing from the caller. Every send goes through one process, which routes
it by the layout in force when it takes it. When a segment is sealed, that process holds the
sends for the segment's hash range. The segment's producer hands back what the broker had not
stored, and those sends go to the segments that replaced it, in the order they were first taken,
followed by what was held. A key's messages therefore keep their order. A caller is answered as
for any other send, once a segment has stored the message, or `{:error, :send_timeout}` once its
`:send_timeout` has passed since the producer took it, however it moved between segments. Each
segment's producer counts its own sends against `:max_pending_messages`, as a partition's does.
So do the sends waiting for a segment, and a new one that would wait over the limit is refused
with `:producer_queue_full`. A send already taken is never refused for want of room: a segment
takes the sends moved to it, from the segments it replaced and those held for its range, even
over its limit, and refuses new sends until it is back under it.

A send whose receipt is lost with its connection, just as its segment is sealed, is sent again to
the segment that replaces it. It may then be stored twice, as a send sent again after any
reconnect can be without deduplication: a segment's deduplication does not reach the segments
that replace it.

Every send to a scalable topic goes through that one process, so a producer that has not yet
been sent its first layout answers `{:error, :not_ready}` through `Pulsar.Producer.await/2`
rather than from `send_async/3` itself. `Pulsar.Producer.await_ready/2` waits for it.

With `:batch_enabled`, each segment's producer batches by entry bucket, as PIP-486 has producers
do. A segment is divided into entry buckets, ranges of the low 16 bits of a key's Murmur3 hash,
and a stream consumer sharing a segment is assigned buckets rather than keys. Each batch holds
messages of one bucket only, and is stamped with the range of hashes its messages span, so the
broker can dispatch the whole batch to the consumer that owns that bucket. A batched message
without a key is in the first bucket. A delayed message is never batched: it is published on its
own, and the broker places one without a key by its producer and sequence id. A key's messages are in one bucket, so they stay in order within a
batch, but a flushed batch is published one bucket at a time, so messages with keys in different
buckets can be published in another order than they were sent. With batching on,
`:batch_builder` is therefore refused: a scalable producer always batches by bucket.

A scalable producer does not chunk messages yet, and refuses `:chunking_enabled`: the
chunks of a message without a key would fall in different buckets. It routes keys by the segment
hash, so it refuses a `:hashing_scheme`, and it publishes with `:shared` access only. A
`segment://` topic is refused: publish to the scalable topic it belongs to.

## Consuming as a Queue

A queue consumer is a `Pulsar.Consumer` with `consumer_type: :queue`. It is started, named,
stopped and declared like any other, and its callback is an ordinary `Pulsar.Consumer.Callback`.
On a client, declare it among the `:consumers`:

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

At runtime, `Pulsar.Consumer.start/1` adds one to a running client.

Each message is delivered to one consumer on the subscription and is acknowledged individually.
A negatively acknowledged message is redelivered after `:redelivery_interval`, when it is set; see
the [acknowledgement and redelivery guide](acknowledgements.md). Messages are not delivered in
order, not even for one key: use a queue consumer where each message can be handled on its own.

Start several separately named queue consumers with the same subscription to spread the load
across them.

A scalable topic needs a `:consumer_type`: the default `:classic` refuses it, naming the two
types that consume one. Every type refuses the `segment://` topics behind a scalable topic. A
queue consumer also takes a regular `persistent://` topic: see
[Migrating Regular Topics](#migrating-regular-topics).
Consumers of every type share one registry on their client, so names are unique across them and
`Pulsar.Client.consumers/1` lists them all.

## Consuming as a Stream

Use a stream consumer, `consumer_type: :stream`, when messages for a key must reach the
callback in order. Declare it on a client or start it at runtime with the same callback API as a
queue consumer.

```elixir
{:ok, consumer} =
  Pulsar.Consumer.start("topic://public/default/orders", "billing", MyApp.OrderHandler,
    consumer_type: :stream,
    name: :billing,
    initial_position: :earliest
  )

:ok = Pulsar.Consumer.await_ready(consumer)
```

Start separately named stream consumers on the same subscription to distribute work. The broker
gives each stream consumer an assignment. Clients must be able to reach the controller broker's
advertised address. The controller can assign an entire segment to one consumer or
share a segment by key buckets. Several workers can run at once, so callbacks on separate
segments can be interleaved. `await_ready/2` waits for the current assignment, including the
drain of any revoked workers. Once those drains finish, an assignment with zero segments is ready.

Acknowledgements are cumulative **within the worker that delivered the message**. A callback's
`{:ok, state}` acknowledges all preceding deliveries on that worker. To defer acknowledgement,
return `{:noreply, state}` and call `Pulsar.Consumer.ack/2` with the delivering worker's PID
and the message ID when processing is complete. Work finished on one callback worker leaves the
other workers' cursors alone. When a worker shares a segment by key bucket, it sends individual
acknowledgements for the messages it received, in callback delivery order.

A callback that returns `{:error, reason, state}` stops its worker before another message can
reach that callback. `Pulsar.Consumer.nack/2` does the same for a deferred delivery that is still
pending. When the segment reattaches, the broker can replay outstanding messages, including an
earlier part of the failed message's batch if batch-index acknowledgements are disabled.
A delivery that fails on every replay can exhaust the segment's restart budget and eventually
restart the client's consumer branch.

When a rebalance takes a segment away or changes how it is shared, the worker stops dispatching
new callbacks and waits for already delivered messages to be acknowledged before releasing its
subscription. An application that holds an acknowledgement also holds that handoff. An incoming
worker retries a possible handoff conflict with backoff and logs the broker's reason if it persists.
`await_ready/2` returns `{:error, :timeout}` when the caller's wait expires.
Closing the stream leaves unacknowledged messages available for redelivery. Stream consumers use
durable subscriptions and reject seeks and negative-acknowledgement redelivery options.

## Queue Segments

A queue consumer runs one process per segment in the topic's layout, sealed ones included, and
follows the layout as it changes:

- A split or merge starts processes for the segments it creates.
- A sealed segment keeps its process until the broker removes the segment from the layout,
  which it does once the topic's retention period has passed and no subscription has anything
  left to read from it. With no retention configured, sealed segments are kept. Messages
  published before the split or merge are delivered from there.
- A drained sealed segment is not reported through `c:Pulsar.Consumer.Callback.reached_end_of_topic/1`.
  The topic continues in the segments that replaced it.

A callback can see which segment its process consumes in the context `init/2` receives:
`:topic` is the `segment://` topic backing it, or the `persistent://` topic a legacy segment
wraps, `:segment` its id, and `:base_topic` the name the consumer was configured with. Segment
ids are not stable the way partition indexes are, since every split and merge creates new ones.

`Pulsar.Consumer.await_ready/2` waits for a queue consumer's processes of every segment in the
current layout.

## Migrating Regular Topics

Pulsar 5 can turn a regular topic, partitioned or not, into a scalable one in place, keeping its
messages and its subscriptions' cursors:

```bash
pulsar-admin scalable-topics migrate tenant/namespace/orders
```

Clients move to the scalable path first, while the topic is still regular. A queue consumer
does so when it is given the whole regular topic, `persistent://` or without a scheme, with
`consumer_type: :queue`, and a producer with `producer_type: :scalable`. A partition's name is
refused. Leaving out the type keeps a classic consumer or producer, for which nothing changes. A
stream consumer cannot move first: `consumer_type: :stream` refuses a regular topic, since the
broker serves stream consumers only on scalable topics. See
[Stream Consumers of a Migrated Topic](#stream-consumers-of-a-migrated-topic).
`non-persistent://` topics cannot be migrated.

Until the migration, the broker presents the topic as one *legacy segment* per partition, or
one for a non-partitioned topic, each wrapping its `persistent://` topic. A queue consumer or
scalable producer runs one process per legacy segment, which subscribes to or publishes on that
topic as a classic consumer or producer would:

- The broker refuses the migration while a consumer or producer that is not on the scalable
  path is attached, as a classic one is. The processes of a queue consumer or scalable producer
  mark their subscriptions and producers as managed by the scalable path, so they do not hold
  it up.
- The migration seals the legacy segments and adds active ones that take what is published
  from then on. The consumer starts processes for the new segments, and starts the processes of
  the legacy segments again, as those of sealed segments, to deliver what their topics still
  hold. A message the legacy processes had delivered but not acknowledged is delivered again.
  The restarted processes do not seek to `:start_timestamp` again, but one whose callback had
  stopped it starts again too.
- `:force_create_topic` creates a missing regular topic, as a non-partitioned one, as it would
  for a classic consumer. With `force_create_topic: false`, a consumer of a missing regular
  topic waits for it, as a classic one does. A producer publishes to a missing regular topic,
  which the broker creates where it allows, as a non-partitioned one, and waits for it where it
  does not.
  A classic producer would have the broker create it with the namespace's default topic type,
  which can be partitioned.
- The producer sends a key to the partition a classic producer would, by its default
  `:murmur3_32` hashing scheme, so a key keeps its partition when a producer turns scalable, and
  a message without a key to any partition. Once the topic is migrated, it sends a key to the
  new segment whose range holds its hash, as on any scalable topic. At the migration it holds
  every send with a key until each partition's process has handed back what the broker had not
  stored, as at a split, so a key's messages keep their order.
- With `:batch_enabled`, a producer batches as on a scalable topic, each partition being one
  entry bucket, so `:batch_builder` is refused. A batch keeps its first message's key, as a
  classic producer's does.

Things to know:

- Messages are not delivered in order, before or after the migration, as with any queue
  consumer.
- On Pulsar 5.0.1, the new segments have no cursor for the subscription until the consumer
  subscribes to them, so with `initial_position: :latest`, the default, messages published to
  them in between are skipped: see [Initial Position](#initial-position). Where the broker does
  not create subscriptions automatically, the consumer cannot subscribe to the new segments
  until an administrator creates the subscription on the migrated topic.
- Partitions added to the topic before the migration are not consumed or published to until
  the consumer or producer opens a new session with the broker, after a reconnect for instance,
  or the migration wraps them. Until then, a producer sends a key to a partition by the number
  of partitions it knows of. Once it knows of more, a key can move to another partition, as with
  a classic producer, and its messages sent around then can be stored out of order.
- A queue consumer never reports the end of a terminated regular topic to
  `c:Pulsar.Consumer.Callback.reached_end_of_topic/1`, whether or not the topic is being
  migrated, since a migration terminates the topic's partitions too. For the same reason, a
  scalable producer holds a send that a terminated regular topic refuses, and answers it
  `{:error, :send_timeout}` once its `:send_timeout` has passed, where a classic producer fails
  it at once.
- A classic and a queue consumer of the same topic and subscription would both default to the
  name `"<topic>-<subscription_name>"`: give one of them a `:name`.

Once the topic is migrated, configure the consumer and producer with its `topic://` name. A
running one follows the topic to its scalable name by itself, but one started again, after a
deploy for instance, looks it up by the name it is given, and the broker deletes the regular
topic, with what was granted on it, once it is drained.

### Stream Consumers of a Migrated Topic

Start a stream consumer on the migrated topic's `topic://` name. It delivers what the legacy
segments hold first, and nothing from the new segments until every message delivered from every
legacy segment is acknowledged. Each new segment takes keys from every partition, so a key's
messages keep their order across the migration.

As of Pulsar 5.0.1, the migration does not create the subscription on the new segments, even
when it exists on the regular topic, and the consumer creates it only when it starts on them.
With `initial_position: :latest`, the default, the subscription starts at their tail and skips
what was published to them before then. Start the consumer with `initial_position: :earliest`,
and keep a retention period that covers the drain of the legacy segments: until the subscription
exists on the new segments, nothing holds their messages for it.

## Initial Position

`:initial_position` only decides where the subscription starts on segments it has no cursor on
yet. A subscription resumes from its cursor on every segment that has one, including the segments
a split or merge creates: the broker creates the subscription on them, at their start, before they
take any message, whether or not a consumer of it is running. This requires the
[broker fix for successor cursors](https://github.com/apache/pulsar/pull/27688). On Pulsar 5.0.1,
a successor without a cursor starts at the tail with `:latest` and at the beginning with
`:earliest`.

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

## Options

Queue and stream consumers take the `Pulsar.Consumer` options that mean the same for them, and
decide the others themselves: see [Consumer types](Pulsar.Consumer.html#module-consumer-types). A
queue consumer always reads on a shared, durable subscription and acknowledges each message
individually, and takes a dead letter policy: see
[Dead Letter Policies](dead_letter_policies.md#scalable-topics). It has no `:start_message_id`,
since a message id names a position in one segment only. A stream consumer reads its assignment
and acknowledges cumulatively, and also refuses `:start_timestamp`, `:redelivery_interval` and
`:dead_letter_policy`, which could rewind, reorder or skip messages of an ordered stream.

`Pulsar.Reader` does not support scalable topics yet.
