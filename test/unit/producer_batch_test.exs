defmodule Pulsar.Producer.BatchTest do
  @moduledoc false
  use ExUnit.Case, async: true

  import Pulsar.Test.Support.BrokerStub, only: [published: 0]

  alias Pulsar.Producer.Worker
  alias Pulsar.Protocol
  alias Pulsar.Protocol.Binary.Pulsar.Proto, as: Binary
  alias Pulsar.Test.Support.BrokerStub
  alias Pulsar.Test.Support.ProducerState

  @deliver_at_time 1_900_000_000_000
  # A frame's size limit that lets through a batch of one short message, but not of two.
  @fits_one_message 70
  @fits_one_keyed_message 95
  @payload_of_60_bytes String.duplicate("x", 60)
  # The broker divides each segment's entry hashes into four equal buckets.
  @entry_bucket_splits [16_384, 32_768, 49_152]

  setup do
    broker = start_supervised!({BrokerStub, self()})

    %{state: ProducerState.new(broker, batch_enabled: true, batch_size: 10)}
  end

  describe "the entry a batch is published as" do
    test "carries the key its messages share", %{state: state} do
      flush(state, [[partition_key: "tenant-1"], [partition_key: "tenant-1"]])

      assert [entry] = published()
      assert entry.metadata.partition_key == "tenant-1"
    end

    test "carries the ordering key its messages share", %{state: state} do
      flush(state, [[ordering_key: "order-1"], [ordering_key: "order-1"]])

      assert [entry] = published()
      assert entry.metadata.ordering_key == "order-1"
    end

    test "carries no key when its messages have none", %{state: state} do
      flush(state, [[], []])

      assert [entry] = published()
      assert entry.metadata.partition_key == nil
      assert entry.metadata.ordering_key == nil
    end

    test "carries the first message's key when they differ, as the Java and Go clients do", %{state: state} do
      flush(state, [[partition_key: "tenant-1"], [partition_key: "tenant-2"]])

      assert [entry] = published()
      assert entry.metadata.partition_key == "tenant-1"
    end

    test "leaves each message its own key", %{state: state} do
      flush(state, [[partition_key: "tenant-1"], [partition_key: "tenant-2"]])

      assert [entry] = published()
      assert keys_in_batch(entry.payload) == ["tenant-1", "tenant-2"]
    end

    test "keeps plain messages in order when the sequence id grows by a byte", %{state: state} do
      flush(%{state | sequence_id: 126}, [[], []])

      assert [entry] = published()
      assert entry.metadata.highest_sequence_id == 128
      assert entry.metadata.uncompressed_size == byte_size(entry.payload)
      assert [{%{sequence_id: 127}, "msg-0"}, {%{sequence_id: 128}, "msg-1"}] = messages_in_batch(entry.payload)
    end

    test "leaves each message its own sequence id, event time and properties", %{state: state} do
      state = %{state | sequence_id: 6}
      flush(state, [[event_time: ~U[2030-01-01 00:00:00Z], properties: %{"a" => 1}], [event_time: 5]])

      assert [entry] = published()
      assert [{first, "msg-0"}, {second, "msg-1"}] = messages_in_batch(entry.payload)
      assert {first.sequence_id, first.event_time} == {7, 1_893_456_000_000}
      assert first.properties == [%Binary.KeyValue{key: "a", value: "1"}]
      assert {second.sequence_id, second.event_time, second.properties} == {8, 5, []}
    end

    test "encodes each message's metadata as protobuf does", %{state: state} do
      long = String.duplicate("é", 100)

      sends =
        for partition_key <- [nil, "", "tenant-1", long],
            ordering_key <- [nil, "", <<255>>],
            properties <- [nil, %{}, %{"a" => "", :b => 1, long => long}],
            event_time <- [nil, 0, 1_893_456_000_000, 2 ** 64 - 1],
            do: [
              partition_key: partition_key,
              ordering_key: ordering_key,
              properties: properties,
              event_time: event_time
            ]

      flush(state, sends)

      assert [entry] = published()

      expected =
        for {opts, index} <- Enum.with_index(sends), into: <<>> do
          payload = "msg-#{index}"

          metadata =
            Binary.SingleMessageMetadata.encode(%Binary.SingleMessageMetadata{
              payload_size: byte_size(payload),
              partition_key: opts[:partition_key],
              ordering_key: opts[:ordering_key],
              properties: Protocol.to_key_value_list(opts[:properties]),
              event_time: opts[:event_time],
              sequence_id: index + 1
            })

          <<byte_size(metadata)::32, metadata::binary, payload::binary>>
        end

      assert entry.payload == expected
    end

    test "names the option that cannot be encoded", %{state: state} do
      for {option, value} <- [
            partition_key: <<255>>,
            properties: %{<<255>> => "value"},
            properties: %{"key" => <<255>>},
            event_time: -1,
            event_time: 2 ** 64
          ] do
        assert_raise Protobuf.EncodeError, ~r/##{option}/, fn -> flush(state, [[{option, value}]]) end
      end

      assert_raise FunctionClauseError, fn -> flush(state, [[properties: [a: 1]]]) end
    end

    test "carries no entry hashes for a partition", %{state: state} do
      flush(state, [[partition_key: "a"]])

      assert [entry] = published()
      assert {entry.metadata.entry_hash_min, entry.metadata.entry_hash_max} == {nil, nil}
    end
  end

  describe "the bytes a batch holds" do
    test "are flushed before a message that would take them past :batch_max_bytes", %{state: state} do
      state = %{state | batch_max_bytes: 100}
      {:noreply, state} = send_message(state, @payload_of_60_bytes, [])
      {:noreply, state} = send_message(state, @payload_of_60_bytes, [])

      assert [entry] = published()
      assert entry.metadata.num_messages_in_batch == 1
      assert state.batch.count == 1
      assert state.batch.bytes == 60
    end

    test "are flushed once they reach :batch_max_bytes", %{state: state} do
      state = %{state | batch_max_bytes: 120}
      {:noreply, state} = send_message(state, @payload_of_60_bytes, [])
      {:noreply, state} = send_message(state, @payload_of_60_bytes, [])

      assert [entry] = published()
      assert entry.metadata.num_messages_in_batch == 2
      assert state.batch.messages == [] and state.batch.bytes == 0
    end

    test "take a message larger than :batch_max_bytes on its own, as a batch of one", %{state: state} do
      {:noreply, state} = send_message(%{state | batch_max_bytes: 10}, @payload_of_60_bytes, [])

      assert [entry] = published()
      assert entry.metadata.num_messages_in_batch == 1
      assert state.batch.messages == []
    end

    test "are counted as payload, whatever the keys and properties", %{state: state} do
      opts = [partition_key: String.duplicate("k", 500), properties: %{"p" => String.duplicate("v", 500)}]
      {:noreply, state} = send_message(%{state | batch_max_bytes: 100}, @payload_of_60_bytes, opts)

      assert published() == []
      assert state.batch.bytes == 60
    end

    test "count only what is left after a message times out", %{state: state} do
      state = %{state | send_timeout: 1_000}
      {:noreply, state} = send_message(state, @payload_of_60_bytes, [])
      {:noreply, state} = send_message(state, "short", [])

      [{short, short_from}, {old, old_from}] = state.batch.messages
      taken_at = old.taken_at - 2_000
      batch = [{short, short_from}, {%{old | taken_at: taken_at}, old_from}]

      {:noreply, state} =
        Worker.handle_info(:expire_sends, put_in(state.batch, %{state.batch | messages: batch, started_at: taken_at}))

      assert state.batch.bytes == 5
    end
  end

  describe "an entry the broker would refuse" do
    # Both are part of the frame, so its size depends on them.
    setup %{state: state} do
      %{state: %{state | producer_id: 1, producer_name: "p"}}
    end

    test "is split in two, in order, when its messages could each be published", %{state: state} do
      state = %{state | batch_max_bytes: false, broker_max_message_size: @fits_one_message}
      flush(state, [[], []])

      assert [first, second] = published()
      assert payloads_in_batch(first.payload) == ["msg-0"]
      assert payloads_in_batch(second.payload) == ["msg-1"]
      assert {first.command.sequence_id, second.command.sequence_id} == {1, 2}
    end

    test "splits again a half that still does not fit", %{state: state} do
      state = %{state | batch_max_bytes: false, broker_max_message_size: @fits_one_message}
      flush(state, [[], [], [], []])

      assert Enum.map(published(), &payloads_in_batch(&1.payload)) == [["msg-0"], ["msg-1"], ["msg-2"], ["msg-3"]]
    end

    test "stamps each half of a scalable topic's entry with the hashes it holds", %{state: state} do
      state = %{
        state
        | segment: 0,
          entry_bucket_splits: [],
          batch_max_bytes: false,
          broker_max_message_size: @fits_one_keyed_message
      }

      flush(state, [[partition_key: "orders-1"], [partition_key: "a"]])

      assert [first, second] = published()
      assert {first.metadata.entry_hash_min, first.metadata.entry_hash_max} == {8_698, 8_698}
      assert {second.metadata.entry_hash_min, second.metadata.entry_hash_max} == {27_058, 27_058}
    end

    test "is refused when it holds one message, and leaves its sequence id for the next", %{state: state} do
      state = %{state | batch_max_bytes: false, broker_max_message_size: @fits_one_message, batch_size: 1}
      [large, small, last] = for _ <- 1..3, do: {self(), make_ref()}

      {:noreply, state} = send_message(state, String.duplicate("x", 200), [], large)
      {:noreply, state} = send_message(state, "msg-1", [], small)
      {:noreply, state} = send_message(state, "msg-2", [], last)

      assert [first, second] = published()
      assert {first.command.sequence_id, second.command.sequence_id} == {1, 2}
      assert_replied(large, {:error, :message_too_large})
      refute_replied(small)
      refute_replied(last)
      assert {state.sequence_id, state.pending_messages, map_size(state.pending_frames)} == {2, 2, 2}
    end
  end

  describe "a scalable topic's segment" do
    setup %{state: state} do
      topic = Pulsar.Topic.segment("topic://public/default/batch", 0, 0xFFFF, 0)
      %{state: %{state | topic: topic, segment: 0, entry_bucket_splits: @entry_bucket_splits}}
    end

    test "publishes one entry per entry bucket, stamped with the hashes its messages span", %{state: state} do
      flush(state, [
        [partition_key: "orders-1"],
        [partition_key: "a"],
        [partition_key: "tenant-42"],
        [partition_key: "key"]
      ])

      assert [first, second] = published()
      assert payloads_in_batch(first.payload) == ["msg-0", "msg-2"]
      assert {first.metadata.entry_hash_min, first.metadata.entry_hash_max} == {8_698, 9_142}
      assert payloads_in_batch(second.payload) == ["msg-1", "msg-3"]
      assert {second.metadata.entry_hash_min, second.metadata.entry_hash_max} == {27_058, 27_204}
    end

    test "puts messages without a key in the first bucket", %{state: state} do
      flush(state, [[], [partition_key: "hello"], []])

      assert [keyless, keyed] = published()
      assert payloads_in_batch(keyless.payload) == ["msg-0", "msg-2"]
      assert {keyless.metadata.entry_hash_min, keyless.metadata.entry_hash_max} == {0, 0}
      assert {keyed.metadata.entry_hash_min, keyed.metadata.entry_hash_max} == {64_071, 64_071}
    end

    test "gives its entry no key, so that a message without one reads as having none", %{state: state} do
      flush(state, [[partition_key: "orders-1"], []])

      assert [entry] = published()
      assert {entry.metadata.partition_key, entry.metadata.ordering_key} == {nil, nil}
      assert keys_in_batch(entry.payload) == ["orders-1", nil]
    end

    test "buckets a message by its ordering key when it carries one", %{state: state} do
      flush(state, [[ordering_key: "a", partition_key: "hello"], [partition_key: "key"]])

      assert [entry] = published()
      assert {entry.metadata.entry_hash_min, entry.metadata.entry_hash_max} == {27_058, 27_204}
    end

    test "gives its entry the first message's key when it is a partition of a regular topic", %{state: state} do
      flush(%{state | topic: "persistent://public/default/batch-partition-0"}, [[partition_key: "orders-1"], []])

      assert [entry] = published()
      assert entry.metadata.partition_key == "orders-1"
      assert {entry.metadata.entry_hash_min, entry.metadata.entry_hash_max} == {0, 8_698}
    end

    test "publishes one stamped entry when its segment has a single bucket", %{state: state} do
      flush(%{state | entry_bucket_splits: []}, [[partition_key: "orders-1"], [partition_key: "hello"]])

      assert [entry] = published()
      assert {entry.metadata.entry_hash_min, entry.metadata.entry_hash_max} == {8_698, 64_071}
    end

    test "batches by bucket whatever its batch builder", %{state: state} do
      flush(key_based(state), [[partition_key: "a"], [partition_key: "key"]])

      assert [entry] = published()
      assert entry.metadata.num_messages_in_batch == 2
    end

    test "answers only the callers of each bucket when receipts arrive in reverse order", %{state: state} do
      state = %{state | batch_size: 4}
      [a, b, c, d] = for _ <- 1..4, do: {self(), make_ref()}
      {:noreply, state} = send_message(state, "one", [], a)
      {:noreply, state} = send_message(state, "two", [partition_key: "hello"], b)
      {:noreply, state} = send_message(state, "three", [], c)
      {:noreply, state} = send_message(state, "four", [partition_key: "hello"], d)
      assert [first, second] = published()
      assert state.pending_messages == 4

      id = %Binary.MessageIdData{ledgerId: 1, entryId: 2}
      receipt = %Binary.CommandSendReceipt{sequence_id: second.command.sequence_id, message_id: id}
      {:noreply, state} = Worker.handle_info({:send_receipt, receipt}, state)
      assert state.pending_messages == 2
      assert_replied(b, {:ok, id})
      assert_replied(d, {:ok, id})
      refute_replied(a)
      refute_replied(c)

      id = %Binary.MessageIdData{ledgerId: 1, entryId: 1}
      receipt = %Binary.CommandSendReceipt{sequence_id: first.command.sequence_id, message_id: id}
      {:noreply, state} = Worker.handle_info({:send_receipt, receipt}, state)
      assert state.pending_messages == 0
      assert_replied(a, {:ok, id})
      assert_replied(c, {:ok, id})
    end

    test "counts a batch's deadline from the oldest send its router took", %{state: state} do
      taken_at = System.monotonic_time(:millisecond) - 5_000

      {:noreply, state} =
        ProducerState.written(
          Worker.handle_cast({:send_message, "routed", [], {self(), make_ref()}, taken_at, :new}, state)
        )

      assert state.batch.started_at == taken_at
    end

    test "counts each bucket's deadline from its oldest routed send", %{state: state} do
      now = System.monotonic_time(:millisecond)
      sends = [{"orders-1", now}, {"a", now - 1_000}, {"tenant-42", now - 2_000}, {"key", now}]

      state =
        for {key, taken_at} <- sends, reduce: state do
          acc ->
            send = {:send_message, "routed", [partition_key: key], {self(), make_ref()}, taken_at, :new}
            {:noreply, next} = Worker.handle_cast(send, acc)
            next
        end

      assert state.batch.started_at == now - 2_000
      {:noreply, state} = ProducerState.written(Worker.handle_info(:flush_batch, state))
      assert [first, second] = published()
      assert state.pending_frames[first.command.sequence_id].taken_at == now - 2_000
      assert state.pending_frames[second.command.sequence_id].taken_at == now - 1_000
    end
  end

  describe "key-based batching" do
    test "publishes one entry per key, each carrying its own", %{state: state} do
      flush(key_based(state), [
        [partition_key: "tenant-1"],
        [partition_key: "tenant-2"],
        [partition_key: "tenant-1"]
      ])

      assert [first, second] = published()
      assert first.metadata.partition_key == "tenant-1"
      assert second.metadata.partition_key == "tenant-2"

      assert first.metadata.num_messages_in_batch == 2
      assert second.metadata.num_messages_in_batch == 1
    end

    test "orders entries by the key that appeared first", %{state: state} do
      flush(key_based(state), [[partition_key: "b"], [partition_key: "a"]])

      assert [first, second] = published()
      assert {first.metadata.partition_key, second.metadata.partition_key} == {"b", "a"}
    end

    test "gives each entry a sequence id range of its own", %{state: state} do
      flush(key_based(state), [
        [partition_key: "tenant-1"],
        [partition_key: "tenant-2"],
        [partition_key: "tenant-1"]
      ])

      assert [first, second] = published()
      assert {first.command.sequence_id, first.command.highest_sequence_id} == {1, 2}
      assert {second.command.sequence_id, second.command.highest_sequence_id} == {3, 3}
    end

    test "groups on the ordering key when a message carries one", %{state: state} do
      flush(key_based(state), [
        [ordering_key: "shared", partition_key: "tenant-1"],
        [ordering_key: "shared", partition_key: "tenant-2"]
      ])

      assert [entry] = published()
      assert entry.metadata.ordering_key == "shared"
      assert entry.metadata.num_messages_in_batch == 2
    end

    test "keeps keyless messages together in one entry", %{state: state} do
      flush(key_based(state), [[], [partition_key: "tenant-1"], []])

      assert [keyless, keyed] = published()
      assert keyless.metadata.partition_key == nil
      assert keyless.metadata.num_messages_in_batch == 2
      assert keyed.metadata.partition_key == "tenant-1"
    end

    test "leaves the whole batch as one entry when it is off", %{state: state} do
      flush(state, [[partition_key: "tenant-1"], [partition_key: "tenant-2"]])

      assert [entry] = published()
      assert entry.metadata.num_messages_in_batch == 2
    end

    test "keeps order within a key, not across them", %{state: state} do
      flush(key_based(state), [[partition_key: "a"], [partition_key: "b"], [partition_key: "a"]])

      assert [first, second] = published()
      assert payloads_in_batch(first.payload) == ["msg-0", "msg-2"]
      assert payloads_in_batch(second.payload) == ["msg-1"]
    end

    test "an entry too large for the broker fails its own callers and leaves the rest alone", %{state: state} do
      state = %{key_based(state) | batch_size: 3, broker_max_message_size: 200}
      [first_a, b, second_a] = for _ <- 1..3, do: {self(), make_ref()}

      {:noreply, state} = send_message(state, "msg-0", [partition_key: "a"], first_a)
      {:noreply, state} = send_message(state, String.duplicate("x", 300), [partition_key: "b"], b)
      {:noreply, state} = send_message(state, "msg-2", [partition_key: "a"], second_a)

      assert [entry] = published()
      assert payloads_in_batch(entry.payload) == ["msg-0", "msg-2"]
      assert {state.sequence_id, map_size(state.pending_frames)} == {2, 1}
      assert_replied(b, {:error, :message_too_large})
      refute_replied(first_a)
      refute_replied(second_a)
    end
  end

  describe "a delayed message on a batching producer" do
    test "carries the delay the caller asked for", %{state: state} do
      send_message(state, "later", deliver_at_time: @deliver_at_time)

      assert [sent] = published()
      assert sent.metadata.deliver_at_time == @deliver_at_time
    end

    test "goes out on its own, unbatched, so the delay applies to it alone", %{state: state} do
      send_message(state, "later", deliver_at_time: @deliver_at_time)

      assert [sent] = published()
      assert sent.payload == "later"
    end

    test "publishes what was already batched first, so it does not overtake it", %{state: state} do
      {:noreply, state} = send_message(state, "first", [])
      {:noreply, state} = send_message(state, "second", [])
      assert [] == published(), "batched messages wait for a flush"

      send_message(state, "later", deliver_at_time: @deliver_at_time)

      assert [batch, delayed] = published()
      assert batch.metadata.num_messages_in_batch == 2
      assert batch.metadata.deliver_at_time == nil
      assert delayed.metadata.deliver_at_time
    end

    test "an oversized delayed send frees only its own slot after flushing a batch", %{state: state} do
      state = %{state | max_pending_messages: 2, broker_max_message_size: 200}
      [first, delayed] = for _ <- 1..2, do: {self(), make_ref()}
      {:noreply, state} = send_message(state, "first", [], first)
      opts = [deliver_at_time: @deliver_at_time]
      {:noreply, state} = send_message(state, String.duplicate("x", 300), opts, delayed)

      assert_replied(delayed, {:error, :message_too_large})
      assert state.pending_messages == 1
      assert [batch] = published()
      receipt = %Binary.CommandSendReceipt{sequence_id: batch.command.sequence_id, message_id: %Binary.MessageIdData{}}
      {:noreply, state} = Worker.handle_info({:send_receipt, receipt}, state)
      assert_replied(first, {:ok, receipt.message_id})
      assert state.pending_messages == 0
    end

    test "takes a sequence id after the batch it flushed", %{state: state} do
      {:noreply, state} = send_message(state, "first", [])
      {:noreply, state} = send_message(state, "second", [])

      {:noreply, state} = send_message(state, "later", deliver_at_time: @deliver_at_time)

      assert [batch, delayed] = published()
      assert {batch.command.sequence_id, batch.command.highest_sequence_id} == {1, 2}
      assert delayed.command.sequence_id == 3
      assert state.sequence_id == 3
    end

    test "leaves the batch alone when no delay was asked for", %{state: state} do
      {:noreply, state} = send_message(state, "a", properties: %{"k" => "v"})

      assert [] == published()
      assert state.batch.count == 1
    end
  end

  describe "a delayed message on a producer that is not batching" do
    test "carries the delay, as it always did", %{state: state} do
      send_message(%{state | batch_enabled: false}, "later", deliver_at_time: @deliver_at_time)

      assert [sent] = published()
      assert sent.metadata.deliver_at_time == @deliver_at_time
    end
  end

  defp send_message(state, payload, opts, from \\ {self(), make_ref()}) do
    ProducerState.written(Worker.handle_cast({:send_message, payload, opts, from}, state))
  end

  defp key_based(state), do: %{state | batch_builder: :key_based}

  defp flush(state, sends) do
    sends
    |> Enum.with_index()
    |> Enum.reduce(%{state | batch_size: length(sends)}, fn {opts, index}, acc ->
      {:noreply, next} = send_message(acc, "msg-#{index}", opts)
      next
    end)
  end

  defp assert_replied({_pid, ref}, reply), do: assert_received({^ref, ^reply})
  defp refute_replied({_pid, ref}), do: refute_received({^ref, _reply})

  defp keys_in_batch(payload), do: Enum.map(messages_in_batch(payload), &elem(&1, 0).partition_key)

  defp payloads_in_batch(payload), do: Enum.map(messages_in_batch(payload), &elem(&1, 1))

  defp messages_in_batch(batch), do: messages_in_batch(batch, [])

  defp messages_in_batch(<<>>, acc), do: Enum.reverse(acc)

  defp messages_in_batch(<<size::32, metadata::bytes-size(size), rest::binary>>, acc) do
    single = Binary.SingleMessageMetadata.decode(metadata)
    payload_size = single.payload_size
    <<payload::bytes-size(^payload_size), tail::binary>> = rest

    messages_in_batch(tail, [{single, payload} | acc])
  end
end
