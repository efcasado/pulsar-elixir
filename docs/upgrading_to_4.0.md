# Upgrading to 4.0

This guide is a code-migration checklist for applications upgrading from 3.x. For details about
new features and internal design, follow the links in [Where to look next](#where-to-look-next).

First, update the dependency:

```elixir
{:pulsar, "~> 4.0", hex: :pulsar_elixir}
```

Leaving `:consumer_count` in configuration raises a startup error. Six changes need an explicit
review even after the application starts:

- Replacing a consumer with several named resources changes how you stop, wait for, and grant
  flow to those consumers.
- Each replacement spends the client's restart budget on its own, so a failure they share
  escalates sooner.
- Reconciliation telemetry renames `:added_groups` to `:added_partitions`, which a handler
  matching the old key misses silently.
- A resource the broker refuses keeps asking instead of exiting, so a supervisor no longer
  hears about it.
- A producer that loses its broker registers again in place, so its sends wait instead of
  failing, and one fenced off no longer takes its topic back.
- A custom `:flow_policy` is passed a negative `:outstanding` when a batch overdraws the window,
  so a policy that grants a fixed refill can still stall.

## 1. Remove `:consumer_count`

4.0 starts one consumer worker for a non-partitioned topic, or one per partition. Remove
`:consumer_count` from consumer configuration and startup calls, including `consumer_count: 1`.
If you omitted the option in 3.x, no consumer configuration change is needed.

For a count greater than one, replace the single consumer with separately named resources on
the same topic and subscription. Update the client's `:consumers` option:

```elixir
# 3.x
consumers = [
  [topic: topic,
   subscription_name: "order-service",
   callback_module: MyApp.OrderHandler,
   subscription_type: :shared,
   name: :orders,
   consumer_count: 2]
]

# 4.0
consumers = [
  [topic: topic,
   subscription_name: "order-service",
   callback_module: MyApp.OrderHandler,
   subscription_type: :shared,
   name: :orders],
  [topic: topic,
   subscription_name: "order-service",
   callback_module: MyApp.OrderHandler,
   subscription_type: :shared,
   name: :orders_2]
]
```

Give every resource a unique name within its client. Consumers on the same topic and
subscription also need distinct broker-visible names. An atom and a string with the same text,
such as `:orders` and `"orders"`, produce the same broker-visible name. This pattern also works
with `:key_shared` and for `:failover` standbys. An `:exclusive` subscription admits only one
consumer per partition across all resources.

The broker sees each replacement under its own `:name` with a `-1` suffix. In 3.x the consumers
above registered as `orders-1` and `orders-2`; in 4.0 they register as `orders-1` and `orders_2-1`,
with the partition before the suffix on a partitioned topic, as in `orders_2-partition-0-1`. Update
broker-side stats, alerts, and tooling that key on consumer names. The broker also orders
`:failover` consumers and places `:key_shared` keys by consumer name, so after the upgrade a
different consumer may become active, or keys may move between consumers once.

If you use a broker connection pool, separately named replacements can share a connection for
a partition. For example, start one four-partition consumer on a client with
`connections_per_broker: 2`, wait for it to be ready, and then start the second consumer. With
no intervening allocations, both workers for each partition get the same slot from the client's
round-robin counter. In 3.x, `consumer_count: 2` assigned two consecutive slots to each
partition. On a failover subscription, a connection loss can now interrupt both the active and
standby worker for an affected partition. Give the replacements separate clients if they need
independent connections.

Each named consumer with a `:dead_letter_policy` starts its own dead letter producer, named after
it. The consumers above use broker producer names `orders-dead-letter-producer-<id>-1` and
`orders_2-dead-letter-producer-<id>-1` for a non-partitioned dead letter topic, where `<id>` is
chosen at random each time the client starts. In 3.x only the first producer existed, as
`orders-dead-letter-producer-atom-<id>-1`, with `-string` in place of `-atom` for a consumer named
by a string. As with consumer names, `:orders` and `"orders"` now give the same name, so two
consumers named that way under one client cannot share a dead letter topic. The default `:shared`
access mode lets both producers publish to the same dead letter topic. With
`dead_letter_policy: [producer: [access_mode: :exclusive]]`, the broker refuses the second
producer, which keeps asking for the topic. A message its consumer diverts meanwhile fails, and
that failure climbs through the consumer.

Each replacement also counts separately against the consumer branch's restart budget,
`:resource_restart_intensity` on `Pulsar.Client`. A failure they all hit, such as a dead letter
topic that refuses writes, cost the branch one restart in 3.x and now costs one per resource. With the default of 3 restarts in 5 seconds, four
replacements giving up together restart the branch: every consumer on the client restarts with
them, and consumers started at runtime are not put back. To keep such a failure to the
replacements, give them a client of their own. Raising `:resource_restart_intensity` also works,
but it widens each resource's own budget as well.

## 2. Update consumer lifecycle operations

Each named consumer has its own lifecycle. Stopping `:orders` no longer stops the additional
consumer. Update operations that should apply to both:

```elixir
for name <- [:orders, :orders_2] do
  :ok = Pulsar.Consumer.stop(name)
end
```

Likewise, call `Pulsar.Consumer.await_ready/2` for each replacement consumer when both must be
ready. If you grant permits manually, call `Pulsar.Consumer.send_flow/3` for each consumer that
should receive them. Pass the same `:client` option used at startup when using a named client.

`Pulsar.Client.consumers/1` now lists each replacement resource separately. Callback state
remains independent per worker.

`Pulsar.Consumer.await_ready/2` and `Pulsar.Consumer.send_flow/3` now refuse a producer's root,
and `Pulsar.Producer.await_ready/2` a consumer's, returning `{:error, :not_found}` immediately.

## 3. Update reconciliation telemetry handlers

The `[:pulsar, :topology, :reconciliation, :stop]` event reports the partitions it started as
`:added_partitions`. It was `:added_groups` in 3.x, so a handler that matches the old key no
longer matches, and nothing reports the mismatch:

```elixir
# 3.x
def handle_event([:pulsar, :topology, :reconciliation, :stop], _measurements, %{added_groups: added}, _config)

# 4.0
def handle_event([:pulsar, :topology, :reconciliation, :stop], _measurements, %{added_partitions: added}, _config)
```

The same event reports a scalable topic's segments, with `:added_segments` and
`:removed_segments` in place of `:added_partitions`. Telemetry detaches a handler that raises, so
one that matches only partition events needs a clause for the rest:

```elixir
def handle_event([:pulsar, :topology, :reconciliation, :stop], _measurements, _metadata, _config), do: :ok
```

## 4. Check resources the broker refuses

In 3.x a consumer or producer the broker refused to start, as it does a missing topic with
`:force_create_topic` off, a denied authorization or an incompatible schema, exited and climbed
through the client's restart budgets. Restarting into the same refusal changed nothing but the
load on the broker. In 4.0 it asks again with a growing wait, up to 30 seconds, for as long as the
refusal lasts, and logs a warning once it is not a passing one. The resource stays registered and
not ready meanwhile.

An application that relied on the exit to stop, for example by watching the resource's root or
the client for a `:DOWN`, now has to ask: `await_ready/2` returns `{:error, :timeout}` while the
broker refuses. A crash, such as a callback that raises, still climbs as it did.

## 5. Check how producers recover

In 3.x a producer worker exited when it lost its broker or the broker closed it, as a topic
unload does. Its pending sends failed with `{:error, {:producer_died, reason}}`, and each restart
counted against the client's restart budgets. In 4.0 the producer registers again in place and
keeps those sends:

- It takes new sends while it registers, and once registered sends everything it holds in the
  order it took them. Only `:send_timeout` and a fence, described below, fail a send it holds, so
  with `send_timeout: false` a send waits for as long as the broker stays away. A caller's
  `:timeout` on `send/3` or `await/2` stops waiting with `{:error, :timeout}`, but the producer
  still sends the message.
- A message sent again keeps its sequence id. On a topic without deduplication, a message the
  broker stored but had not acknowledged when the connection went down is stored twice. With
  deduplication, its send answers `{:ok, :deduplicated}`.
- A broker that fails to store a message, as with `:PersistenceError`, answered the send with that
  error in 3.x. In 4.0 the producer registers again and sends it again. `:ChecksumError`,
  `:NotAllowedError` and `:TopicTerminatedError` still answer the sends they concern.

A producer the broker fences off, because a newer one has had the topic since, also stays up. In
3.x it exited, and under `:exclusive_with_fencing` its restart took the topic back from the
producer that had fenced it. In 4.0 it stays not ready and answers every send with
`{:error, {:ProducerFenced, message}}`. Stop it and start it again for it to ask for the topic as a
new producer. A dead letter producer belongs to its consumer, so stop and start the consumer
instead.

## 6. Check custom flow policies

The broker sends whole entries while a consumer holds any permits and charges every message in
them, so a batch larger than what was left overdraws the window. In 3.x the consumer counted its
outstanding permits down to zero and no further, so it lost track of the deficit. A refill smaller
than the deficit left the broker with no permits, and the consumer stalled. With default settings
on both sides, a batching producer's consumer stopped after 200 messages.

In 4.0 the count goes below zero. `:auto` grants `:flow_refill` plus the deficit. A custom
`:flow_policy` is passed the negative `:outstanding`. A policy that waits for it to reach exactly
`0` can now miss it, and one that grants a fixed refill can still stall the consumer behind a
batching producer. Compare with `<=` and add the deficit to what it grants:

```elixir
def decide(%{outstanding: outstanding}, refill) when outstanding <= 20,
  do: {:grant, refill - min(outstanding, 0)}
```

A caller that grants permits with `Pulsar.Consumer.send_flow/3` and counts what its consumer is
charged, for example from the `:consumed` its policy reports, has to count below zero the same
way.

## Final checklist

- Remove every `consumer_count` option, even when its value is `1`.
- Replace higher counts with uniquely named consumers on the same subscription.
- Update broker-side tooling that keys on the replacements' consumer names or on dead letter
  producer names.
- Leave dead letter producers of those consumers on the default `:shared` access mode.
- Decide whether replacements that can fail together need a client of their own.
- Update lifecycle and manual-flow operations to address the replacement resources.
- Rename `:added_groups` to `:added_partitions` in reconciliation telemetry handlers.
- Replace code that waits for a refused resource to exit with a bounded `await_ready/2`.
- Keep a `:send_timeout` on producers whose callers must not wait out a broker outage.
- Enable deduplication on topics where a message stored twice after a reconnection matters.
- Stop and start a fenced-off producer, or the consumer of a fenced-off dead letter producer,
  that should ask for its topic again.
- Make custom flow policies, and callers that count permits for `send_flow/3`, cover a negative
  `:outstanding`.

## Where to look next

- When upgrading beyond 4.0.0, review the new default
  [ACK grouping](acknowledgements.md#grouping-individual-acknowledgements) and
  [manual message ID validation](acknowledgements.md#manual-acknowledgement).
- `Pulsar.Client` documents declared resources.
- `Pulsar.Consumer` documents startup, readiness, flow control, and stopping.
- `Pulsar.Consumer.Callback` documents scaling consumers and callback lifecycle events.
- The [architecture guide](architecture.md) covers ownership, startup, and recovery.
- Applications upgrading from 2.x should also follow the [3.0 upgrade guide](upgrading_to_3.0.md).
