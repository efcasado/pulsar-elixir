# Scalable Topics

Pulsar 5 adds scalable topics, named `topic://tenant/namespace/name`. Instead of a fixed set of
partitions, a scalable topic is divided into segments, each owning a range of key hashes. The
broker can split a busy segment in two or merge quiet neighbours into one while producers and
consumers keep running. A split or merge seals the segments it replaces: they take no new
messages, but keep the ones already published until every subscription has read them.

Pulsar 5 consumes them through three kinds of consumer, described in its
[consumer model](https://pulsar.apache.org/docs/next/concepts-scalable-topics/#consumer-model): queue,
stream and checkpoint consumers. This client provides the queue consumer, `Pulsar.QueueConsumer`.
Producing to scalable topics, and the stream and checkpoint consumers, are not supported yet.

## Requirements

A Pulsar 5 broker with scalable topics enabled (`scalableTopicsEnabled`, on by default). On an
older broker, or one with scalable topics turned off, a queue consumer cannot run.

## Consuming as a Queue

`Pulsar.QueueConsumer` is started, named, stopped and declared like a `Pulsar.Consumer`, and its
callback is an ordinary `Pulsar.Consumer.Callback`. On a client, declare it as
`{Pulsar.QueueConsumer, opts}` among the `:consumers`:

```elixir
{Pulsar.Client,
 host: "pulsar://localhost:6650",
 consumers: [
   {Pulsar.QueueConsumer,
    topic: "topic://public/default/orders",
    subscription_name: "order-service",
    callback_module: MyApp.OrderHandler}
 ]}
```

At runtime, `Pulsar.QueueConsumer.start/1` adds one to a running client.

Each message is delivered to one consumer on the subscription and is acknowledged individually.
A negatively acknowledged message is redelivered after `:redelivery_interval`, when it is set; see
the [acknowledgement and redelivery guide](acknowledgements.md). Messages are not delivered in
order, not even for one key: use a queue consumer where each message can be handled on its own.

Start several separately named queue consumers with the same subscription to spread the load
across them.

`Pulsar.Consumer` refuses scalable topics, and both modules refuse the `segment://` topics behind
them. A queue consumer is still a consumer: it shares one registry with the others on its client,
so names are unique across both modules, `Pulsar.Client.consumers/1` lists both, and either
module's `stop/2`, `await_ready/2`, `ack/2` or `nack/2` acts on either kind.

## Segments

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
`:topic` is the `segment://` topic backing it, `:segment` its id, and `:base_topic` the
`topic://` name the consumer was configured with. Segment ids are not stable the way partition
indexes are, since every split and merge creates new ones.

`Pulsar.QueueConsumer.await_ready/2` waits for the processes of every segment in the current
layout.

## Initial Position

`:initial_position` only decides where the subscription starts on segments it has no cursor on
yet. A subscription resumes from its cursor on every segment that has one, including the segments
a split or merge creates: the broker creates the subscription on them, at their start, before they
take any message, whether or not a consumer of it is running. A consumer at `:latest` therefore
loses nothing across splits and merges.

`:start_timestamp` is a seek, as on any other topic: each segment's consumer moves the
subscription's cursor on that segment to the given publish time whenever it subscribes, including
after a restart.

## Topic Creation

As for other topics, `:force_create_topic` (default `true`) lets the broker create a scalable
topic that does not exist yet, if its auto-creation policy allows it. A queue consumer asks again
every time it opens a new session, after a reconnect for instance, so with the default a scalable
topic deleted while one runs is created again. With `force_create_topic: false`, a consumer of a
missing topic cannot run, and the failure escalates like that of any other resource that cannot
run: see [Error Propagation](architecture.md#error-propagation).

## Options

A queue consumer takes the `Pulsar.Consumer` options that mean the same for it, listed in
`Pulsar.QueueConsumer`. It decides the others itself: it always reads on a shared, durable
subscription and acknowledges each message individually. It has no dead letter policy, since the
dead letter topic would have to be a scalable topic, which this client cannot produce to yet, and
no `:start_message_id`, since a message id names a position in one segment only.

`Pulsar.Reader` and `Pulsar.Producer` do not support scalable topics yet.
