# Acknowledgement and Redelivery

## What an Acknowledgement Means

A consumer reads through a subscription. Acknowledging a message tells the broker that the
subscription no longer owes that message; it does not delete the message from the topic or affect
another subscription.

The safe order is therefore:

1. Receive the message
2. Finish the side effect it represents
3. Acknowledge it

If the process stops before step 3, the broker can deliver the message again. If the side effect
finished but its acknowledgement did not reach the broker, the message can also be delivered
again. Pulsar consumption is at-least-once, so downstream work should be idempotent or deduplicated
even when every callback normally succeeds.

## The Callback Makes the Decision

`Pulsar.Consumer.Callback`'s `handle_message/2` callback returns what should happen to the current
message:

| Result | Message outcome | Worker outcome |
| --- | --- | --- |
| `{:ok, state}` | Acknowledge | Continue |
| `{:error, reason, state}` | Negatively acknowledge | Stream workers exit for replay. Other workers continue. |
| `{:noreply, state}` | Neither; the application decides later | Continue |
| `{:stop, reason, state}` | Acknowledge | Finish with `reason` |

The same outcomes apply to `handle_invalid_message/2`. Its default implementation acknowledges
the invalid message so corrupt or incomplete data is not redelivered forever. Override it and
return `{:error, reason, state}` when an invalid-message class should deliberately be retried and,
with a dead letter policy, eventually diverted:

```elixir
def handle_invalid_message(
      %Pulsar.Message{validation_error: :decompression_failed},
      state
    ) do
  {:error, :unreadable_payload, state}
end

def handle_invalid_message(_message, state), do: {:ok, state}
```

This needs `:redelivery_interval`; without one the NACK remains outstanding as described below.
Use individual acknowledgement when a failed message must reach the DLQ: a later cumulative ACK
can pass it and acknowledge it before it is redelivered.

Most consumers only need automatic acknowledgement:

```elixir
defmodule Billing do
  use Pulsar.Consumer.Callback

  def handle_message(%Pulsar.Message{payload: order}, state) do
    case MyApp.Billing.charge(order) do
      :ok -> {:ok, state}
      {:error, reason} -> {:error, reason, state}
    end
  end
end

{:ok, consumer} =
  Pulsar.Consumer.start("orders", "billing", Billing,
    redelivery_interval: 5_000
  )

:ok = Pulsar.Consumer.await_ready(consumer)
```

Here a successful charge is acknowledged automatically. A failed charge is marked for redelivery,
which the configured interval requests from the broker.

> #### A NACK does not schedule itself {: .warning}
>
> `:redelivery_interval` is absent by default. Without it, `{:error, ...}` and
> `Pulsar.Consumer.nack/2` report a NACK but no timer asks the broker to redeliver it. The message
> remains unacknowledged and normally returns only after the consumer reconnects or restarts.

## Buffering acknowledgements

Classic and queue workers buffer automatic and manual acknowledgements to reduce broker
commands and socket writes. Each worker flushes at 100 distinct entries or when it handles
a timer set for 100 ms after the first pending ACK. Later ACKs leave that timer running.

Some ACKs flush the buffer and then go out at once: those for a callback stop, an invalid
message or a dead-lettered message, and a manual list with a chunk's first-chunk ID or an ACK
set without a batch index. With `:redelivery_interval`, a NACK and its redelivery request also
flush the buffer first.

A producer batch counts as one entry. With individual ACKs, the entry enters the buffer
when all its messages have been acknowledged. With [batch-index ACKs](#batch-index-acks),
it can enter sooner. Each ACK updates the same set of outstanding indexes until the worker
sends it or the whole entry is complete.

For cumulative ACKs, the worker keeps only the furthest cursor. Each call contributes at
most one target entry toward the threshold. Advancing within that entry counts only once.
Stream consumers send ACKs immediately and track their receipts.

`ack_buffer_size` (1–10,000) sets the flush threshold. Choose it independently of the
producer's batch size. When batches average 90 messages, 100 complete entries cover
about 9,000 messages. Reduce the threshold to keep fewer processed messages pending.

The worker combines the entire list passed to `Pulsar.Consumer.ack/2` with pending ACKs
before checking the threshold. Set `ack_buffer_size` to `1` to flush each call immediately.

When traffic pauses, a partially filled buffer can wait for the timer even after the
last callback finishes. To shorten that wait, set `ack_flush_interval_ms` in milliseconds.
A shorter interval can increase the number of ACK frames.

```elixir
Pulsar.Consumer.start("orders", "billing", Billing,
  ack_flush_interval_ms: 10
)
```

With individual ACKs, each chunk of a chunked message counts as one entry. Each individual ACK frame carries at
most 10,000 entries. The worker splits it further if the encoded frame exceeds the broker's
size limit. It sends all parts in the same flush.

A slow callback can delay a flush. The timer preserves the callback's idle timeout.
The broker's `maxUnackedMessagesPerConsumer` counts messages. If it reaches its limit before
the buffer fills, dispatch can pause until the timer fires. Reduce the size or interval
if this limits throughput.

The worker tries to flush before the callback's `terminate/2`. A crash can lose or repeat
an ACK. When the worker handles a disconnect or a broker-requested close, it discards pending
entries, so the broker can redeliver messages you already processed.

## Manual Acknowledgement

Return `{:noreply, state}` when work continues outside the callback. Pass two opaque values to
that work:

- `self()`, the worker pid that received the message
- `message.message_id`, the broker message id

The process doing the work calls `Pulsar.Consumer.ack/2` or `Pulsar.Consumer.nack/2` when it knows
the outcome, whatever the consumer's type.

An `:ok` from `ack/2` means the worker accepted the IDs. It may still be waiting to send
the ACKs to the broker.

Pass the original IDs unchanged to the worker that delivered them. Both functions return
`{:error, :invalid_message_id}` for plain maps or malformed IDs, such as a batch index
outside its batch. The worker receives none of the IDs in a rejected list. Earlier calls
remain in effect.

A stream consumer (`consumer_type: :stream`) acknowledges cumulatively: an ACK also covers every
earlier delivery on the same worker. Work that finishes out of order, as in the example below, can
then acknowledge a message whose work later fails. Finish a stream consumer's work in delivery
order. A NACK for a pending stream delivery stops the worker so the broker can replay outstanding
messages.

```elixir
defmodule AsyncBilling do
  use Pulsar.Consumer.Callback

  def handle_message(%Pulsar.Message{} = message, state) do
    worker = self()

    Task.Supervisor.start_child(MyApp.TaskSupervisor, fn ->
      case MyApp.Billing.charge(message.payload) do
        :ok -> Pulsar.Consumer.ack(worker, message.message_id)
        {:error, _reason} -> Pulsar.Consumer.nack(worker, message.message_id)
      end
    end)

    {:noreply, state}
  end
end
```

The pid is deliberately the short-lived worker, not the stable consumer root or its registered
name. An acknowledgement carries that worker's broker-side consumer id, so another worker cannot
answer for it.

A call to a worker that has already exited returns `{:error, :noproc}`. If the worker exits
before replying, the error carries its exit reason. Pulsar can redeliver messages the broker
still considers unacknowledged.

Do not call `Pulsar.Consumer.ack(self(), ...)` synchronously from inside the callback. The callback
already runs in that GenServer, so it would call itself and exit with `:calling_self`. Capture the
pid and hand it to another process as above, or return `{:ok, state}` for automatic acknowledgement.

Treat `message.message_id` as opaque. A chunked message can carry several broker ids, and both
`ack/2` and `nack/2` accept that value directly. They also accept a list of ids when one call should
cover several messages.

## ACK Scope

There are two independent controls, not three mutually exclusive ACK modes:

- `:ack_type` chooses **individual** or **cumulative** scope
- `:batch_index_ack_enabled` chooses whether an ACK can identify messages within a batch

Together they produce four useful combinations:

| `ack_type` | Batch-index ACK | What is acknowledged |
| --- | --- | --- |
| `:individual` | `false` | Named messages; a batch is sent as one entry after all its messages are acknowledged |
| `:individual` | `true` | Named messages, tracked individually within their batch |
| `:cumulative` | `false` | Everything through the target entry; a partial batch stops at the preceding safe entry |
| `:cumulative` | `true` | Everything through the target message, including its position within a batch |

[Batching](batching.html#narrowing-redelivery-with-batch_index_ack_enabled) covers a batch too large to acknowledge by index.

`ack_type: :individual` is the default and works with every subscription type. Cumulative
acknowledgement requires an `:exclusive` or `:failover` subscription, because `:shared` and
`:key_shared` subscriptions have no single cursor to move. Invalid combinations are refused when
the consumer starts.

### Individual ACKs

Individual acknowledgement is the safe general-purpose choice. One message can fail or finish
later without a successful sibling acknowledging it. It suits parallel and out-of-order work,
including `:shared` and `:key_shared` subscriptions.

Without batch-index acknowledgement, the client counts successful members of a batch locally and
acknowledges the entry once every member is done. Enable batch-index acknowledgement when a partly
processed batch should redeliver only the messages still outstanding.

### Cumulative ACKs

A cumulative ACK covers every message before its target as well as the target itself:

```elixir
{:ok, consumer} =
  Pulsar.Consumer.start("events", "projector", Projector,
    subscription_type: :exclusive,
    ack_type: :cumulative
  )
```

When `Pulsar.Consumer.ack/2` receives several ids, the client sends only the furthest cumulative
target. Automatic acknowledgement still happens after each callback that returns `{:ok, state}`;
use `{:noreply, state}` between checkpoints when the intended behavior is one ACK covering several
successfully processed messages:

```elixir
def handle_message(message, %{since_checkpoint: count} = state) do
  :ok = MyApp.Projector.apply_in_order(message)
  state = %{state | since_checkpoint: count + 1}

  if state.since_checkpoint == 100 do
    # This ACK also covers the preceding 99 messages.
    {:ok, %{state | since_checkpoint: 0}}
  else
    {:noreply, state}
  end
end
```

> #### A later cumulative ACK passes earlier failures {: .warning}
>
> Cumulative scope does not remember that an earlier message was deferred or NACKed. A later ACK
> acknowledges everything through its target, including that earlier message. Use cumulative
> acknowledgement only when processing is ordered and a later success proves the whole prefix is
> complete. Use individual acknowledgement when messages can finish or fail independently.

### Batch-Index ACKs

With `batch_index_ack_enabled: true`, the client sends an `ack_set` describing which messages of a
batch remain outstanding. Individual ACKs can clear separate indexes; cumulative ACKs clear the
whole prefix through their target. See [Batching](batching.html) for entry boundaries, redelivery,
and the effect on backlog metrics.

> #### Requires broker support, and cannot be detected {: .warning}
>
> The broker must set `acknowledgmentAtBatchIndexLevelEnabled=true`. Without it, the broker ignores
> the set and can acknowledge the whole entry, including messages the application has not
> processed. The protocol does not expose the setting, so the client cannot validate it.

## What a NACK Does

A NACK says that processing did not succeed; it does not undo callback state or immediately pull
the message back. With `:redelivery_interval` configured, the worker collects NACKed message ids.
On each interval it asks the broker to redeliver their entries and starts collecting again.

Redelivery is entry-based:

- An unbatched message is requested on its own
- NACKing several members of one batch produces one redelivery request for the entry
- Without batch-index state, previously acknowledged members of that batch can be delivered again

The broker increments the redelivery count when it sends the message again. A dead letter policy
can divert it after enough attempts; see [Dead Letter Policies](dead_letter_policies.html) for the
retry threshold, failure behavior, and telemetry.

## Batches and Chunks

The broker stores and acknowledges entries, while callbacks see logical messages. Usually those
are the same thing, but producer features can change the relationship:

- A **batch** puts several messages in one entry. Individual ACKs are counted off until the entry
  is complete, unless batch-index acknowledgement is enabled. See [Batching](batching.html).
- A **chunked message** spans several entries. Its `message.message_id` covers every chunk, so pass
  it through unchanged when acknowledging manually. See [Chunking](chunking.html).

These are why application code should not inspect, reconstruct, or persist assumptions about the
shape of a message id.

## Choosing a Configuration

| Workload | Recommended starting point |
| --- | --- |
| Independent or parallel processing | Default individual ACKs |
| Ordered processing with periodic checkpoints | Cumulative ACKs on `:exclusive` or `:failover` |
| Partial batches should redeliver narrowly | Add `batch_index_ack_enabled: true` after verifying broker support |
| Work finishes outside the callback | Return `{:noreply, state}` and pass the worker pid and message id to it |
| Failed work should retry | Set `:redelivery_interval` and return `{:error, ...}` or NACK manually |
| Repeated failures need parking | Add a dead letter policy as well as a redelivery interval |

Whatever the configuration, acknowledge only after the durable side effect is complete and make
that side effect safe to repeat. A worker or connection can fail between the side effect and its
ACK, and no ACK strategy can make that boundary exactly-once by itself.
