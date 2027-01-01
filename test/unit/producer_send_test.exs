defmodule Pulsar.Producer.SendTest do
  @moduledoc false
  use ExUnit.Case, async: true

  import ExUnit.CaptureLog, only: [with_log: 1]
  import Pulsar.Test.Support.BrokerStub, only: [published: 0]

  alias Pulsar.Producer.Worker
  alias Pulsar.Protocol.Binary.Pulsar.Proto, as: Binary
  alias Pulsar.Test.Support.BrokerStub
  alias Pulsar.Test.Support.ProducerState

  setup do
    broker = start_supervised!({BrokerStub, self()})

    %{state: ProducerState.new(broker, send_timeout: 50)}
  end

  test "answers a chunked message once, at its last receipt, and reports it complete", ctx do
    event = [:pulsar, :producer, :chunk, :complete]
    ref = :telemetry_test.attach_event_handlers(self(), [event])
    on_exit(fn -> :telemetry.detach(ref) end)
    %{producer_name: name} = ctx.state

    state = %{ctx.state | chunking_enabled: true, max_message_size: 8}
    {whole, state} = send_message(state, "a")
    {chunked, state} = send_message(state, String.duplicate("x", 24))

    state = receipt(state, 1)
    assert_replied(whole, {:ok, message_id(1)})

    state = state |> receipt(4) |> receipt(2)
    {_pid, tag} = chunked
    refute_received {^tag, _reply}
    refute_received {^event, ^ref, _measurements, %{producer_name: ^name}}

    state = receipt(state, 3)
    assert_received {^tag, {:ok, %{uuid: uuid, num_chunks: 3} = message_id}}
    assert message_id.first_chunk_message_id == message_id(2)
    assert message_id.last_chunk_message_id == message_id(4)
    assert_received {^event, ^ref, %{num_chunks: 3}, %{producer_name: ^name, uuid: ^uuid}}
    refute_received {^event, ^ref, _measurements, %{producer_name: ^name}}
    assert state.pending_messages == 0
    assert state.pending_frames == %{}
  end

  test "reports a chunked message as it is split, and each chunk as it goes out", ctx do
    start = [:pulsar, :producer, :chunk, :start]
    sent = [:pulsar, :producer, :chunk, :sent]
    ref = :telemetry_test.attach_event_handlers(self(), [start, sent])
    on_exit(fn -> :telemetry.detach(ref) end)
    %{producer_name: name} = ctx.state

    state = %{ctx.state | chunking_enabled: true, max_message_size: 8}
    {_whole, state} = send_message(state, "a")
    {_chunked, _state} = send_message(state, String.duplicate("x", 20))

    assert_received {^start, ^ref, %{total_size: 20, num_chunks: 3, chunk_size: 8}, %{producer_name: ^name, uuid: uuid}}
    refute_received {^start, ^ref, _measurements, %{producer_name: ^name}}

    for {chunk_id, chunk_size, sequence_id} <- [{0, 8, 2}, {1, 8, 3}, {2, 4, 4}] do
      assert_received {^sent, ^ref, %{chunk_id: ^chunk_id, chunk_size: ^chunk_size},
                       %{producer_name: ^name, uuid: ^uuid, sequence_id: ^sequence_id}}
    end
  end

  test "answers each send from the receipts that came together, whatever each one says", ctx do
    {whole, state} = send_message(ctx.state, "a")
    {discarded, state} = send_message(state, "b")
    {chunked, state} = send_message(%{state | chunking_enabled: true, max_message_size: 8}, String.duplicate("x", 16))
    {waiting, state} = send_message(state, "c")

    unpersisted = %Binary.MessageIdData{ledgerId: 2 ** 64 - 1, entryId: 2 ** 64 - 1}

    receipts =
      for {sequence_id, message_id} <- [
            {1, message_id(1)},
            {2, unpersisted},
            {99, message_id(99)},
            {3, message_id(3)},
            {4, message_id(4)}
          ],
          do: %Binary.CommandSendReceipt{sequence_id: sequence_id, message_id: message_id}

    {{:noreply, state}, _log} = with_log(fn -> Worker.handle_info({:send_receipts, receipts}, state) end)

    assert_replied(whole, {:ok, message_id(1)})
    assert_replied(discarded, {:ok, :deduplicated})
    {_pid, tag} = chunked
    assert_received {^tag, {:ok, %{num_chunks: 2}}}
    {_pid, tag} = waiting
    refute_received {^tag, _reply}
    assert {state.pending_messages, Map.keys(state.pending_frames)} == {1, [5]}
  end

  test "describes each message in the metadata it goes out with", ctx do
    payload = String.duplicate("x", 200)

    for {compression, type} <- [none: nil, lz4: :LZ4], version <- [nil, "", String.duplicate("v", 200)] do
      state = %{ctx.state | compression: compression, schema_version: version, sequence_id: 299}
      before = System.system_time(:millisecond)
      send_message(state, payload)

      assert [%{metadata: metadata}] = published()
      assert metadata.producer_name == state.producer_name
      assert metadata.sequence_id == 300
      assert metadata.publish_time in before..System.system_time(:millisecond)
      assert metadata.uncompressed_size == 200
      assert metadata.compression == type
      assert metadata.schema_version == version
      assert metadata.num_messages_in_batch == nil
      assert metadata.chunk_id == nil
    end
  end

  test "describes each chunk in the metadata it goes out with", ctx do
    state = %{ctx.state | chunking_enabled: true, max_message_size: 8}
    send_message(state, String.duplicate("x", 20))

    assert [%{metadata: %{uuid: uuid, publish_time: time}} | _] = entries = published()

    for {%{metadata: metadata}, index} <- Enum.with_index(entries) do
      assert %{uuid: ^uuid, chunk_id: ^index, num_chunks_from_msg: 3, total_chunk_msg_size: 20} = metadata
      assert metadata.publish_time == time
      assert {metadata.sequence_id, metadata.uncompressed_size} == {index + 1, 20}
    end
  end

  describe "a send the broker never acknowledges" do
    test "answers its caller and stops tracking it", ctx do
      {from, state} = send_message(ctx.state, "a")

      assert map_size(state.pending_frames) == 1
      assert [_frame] = published()

      state = expire(state)

      assert_replied(from, {:error, :send_timeout})
      assert state.pending_frames == %{}
    end

    test "answers every caller of a batch it carried", ctx do
      state = %{ctx.state | batch_enabled: true, batch_size: 2}

      {first, state} = send_message(state, "a")
      {second, state} = send_message(state, "b")

      state = expire(state)

      assert_replied(first, {:error, :send_timeout})
      assert_replied(second, {:error, :send_timeout})
      assert state.pending_frames == %{}
      assert state.pending_messages == 0
    end

    test "drops the rest of a chunked message with it", ctx do
      state = %{ctx.state | chunking_enabled: true, max_message_size: 8}

      {from, state} = send_message(state, String.duplicate("x", 24))
      assert map_size(state.pending_frames) == 3

      state = expire(state)

      assert_replied(from, {:error, :send_timeout})
      assert state.pending_frames == %{}

      # Three frames, one caller: the count lands back on nothing owed.
      assert state.pending_messages == 0
    end

    test "leaves an already answered send alone", ctx do
      {from, state} = send_message(ctx.state, "a")
      [sequence_id] = Map.keys(state.pending_frames)

      receipt = %Binary.CommandSendReceipt{sequence_id: sequence_id, message_id: message_id()}
      {:noreply, state} = Worker.handle_info({:send_receipts, [receipt]}, state)
      assert_replied(from, {:ok, message_id()})

      # The timer still comes due; by then it is carrying nothing.
      state = expire(state)

      refute_received {_ref, {:error, :send_timeout}}
      assert state.pending_frames == %{}
    end

    test "spares a send that has not been waiting long enough", ctx do
      {first, state} = send_message(ctx.state, "a")

      # Only the first is old enough once the timer comes due.
      Process.sleep(60)
      {_second, state} = send_message(state, "b")

      {:noreply, state} = Worker.handle_info(:expire_sends, state)

      assert_replied(first, {:error, :send_timeout})
      refute_received {_ref, {:error, :send_timeout}}
      assert map_size(state.pending_frames) == 1
      refute is_nil(state.send_timeout_timer), "re-aimed at the send it is still carrying"
    end

    test "arms one timer for the producer, not one per send", ctx do
      {_from, state} = send_message(ctx.state, "a")
      armed = state.send_timeout_timer

      {_from, state} = send_message(state, "b")
      {_from, state} = send_message(state, "c")

      assert state.send_timeout_timer == armed
      assert map_size(state.pending_frames) == 3
    end

    test "answers a caller still waiting to be batched", ctx do
      state = %{ctx.state | batch_enabled: true, batch_size: 100, flush_interval: 30_000}

      {from, state} = send_message(state, "a")

      assert state.batch.count == 1
      assert [] == published(), "nothing was published: it is waiting for a flush"

      state = expire(state)

      assert_replied(from, {:error, :send_timeout})
      assert state.batch.messages == []
      assert state.batch.started_at == nil
      assert state.pending_messages == 0
    end

    test "spares a batch that has not been waiting long enough", ctx do
      state = %{ctx.state | batch_enabled: true, batch_size: 100, flush_interval: 30_000}

      {_from, state} = send_message(state, "a")
      {:noreply, state} = Worker.handle_info(:expire_sends, state)

      refute_received {_ref, {:error, :send_timeout}}
      assert state.batch.count == 1
      assert state.batch.started_at
    end

    test "hands a flushed batch the time its oldest message was taken, not a fresh one", ctx do
      state = %{ctx.state | batch_enabled: true, batch_size: 2}

      {_first, state} = send_message(state, "a")

      # As if the first message had been sitting in the batch for a second.
      [{message, from}] = state.batch.messages
      taken_at = message.taken_at - 1_000

      state =
        put_in(state.batch, %{state.batch | messages: [{%{message | taken_at: taken_at}, from}], started_at: taken_at})

      {_second, state} = send_message(state, "b")

      assert [%{taken_at: ^taken_at}] = Map.values(state.pending_frames)
      assert is_nil(state.batch.started_at)
    end

    test "answers only the batched messages whose own time has run out", ctx do
      state = %{ctx.state | batch_enabled: true, batch_size: 100, send_timeout: 1_000}
      {old, state} = send_message(state, "old")
      {_fresh, state} = send_message(state, "fresh")

      # As if the first had been waiting for longer than the timeout.
      [{fresh_message, fresh_from}, {old_message, old_from}] = state.batch.messages
      taken_at = old_message.taken_at - 2_000
      batch = [{fresh_message, fresh_from}, {%{old_message | taken_at: taken_at}, old_from}]

      {:noreply, state} =
        Worker.handle_info(:expire_sends, put_in(state.batch, %{state.batch | messages: batch, started_at: taken_at}))

      assert_replied(old, {:error, :send_timeout})
      refute_received {_ref, {:error, :send_timeout}}
      assert [{%{payload: "fresh"}, _from}] = state.batch.messages
      assert state.batch.started_at == fresh_message.taken_at
      assert state.pending_messages == 1
    end

    test "schedules nothing when the timeout is off", ctx do
      {_from, state} = send_message(%{ctx.state | send_timeout: false}, "a")

      assert is_nil(state.send_timeout_timer)
      refute_received :expire_sends
    end
  end

  describe "a send the broker rejects" do
    test "drops the rest of a chunked message with it", ctx do
      state = %{ctx.state | chunking_enabled: true, max_message_size: 8}

      {from, state} = send_message(state, String.duplicate("x", 24))
      assert map_size(state.pending_frames) == 3

      state = reject_oldest(state)

      assert_replied(from, {:error, {:NotAllowedError, "not allowed"}})
      assert state.pending_frames == %{}

      # Same again: three frames, one caller.
      assert state.pending_messages == 0
    end

    # Chunks left behind expired later, answering a caller that already had its error.
    test "answers its caller once, and not again when the timer comes due", ctx do
      state = %{ctx.state | chunking_enabled: true, max_message_size: 8}

      {from, state} = send_message(state, String.duplicate("x", 24))
      state = state |> reject_oldest() |> expire()

      assert_replied(from, {:error, {:NotAllowedError, "not allowed"}})
      refute_received {_ref, {:error, :send_timeout}}
      assert state.pending_messages == 0
    end
  end

  describe "a producer carrying its limit of sends" do
    test "refuses another rather than queueing it", ctx do
      state = %{ctx.state | max_pending_messages: 1}

      {_from, state} = send_message(state, "a")

      {refused, {:noreply, ^state}} = cast(state, "b")

      assert_replied(refused, {:error, :producer_queue_full})
    end

    test "counts messages waiting to be batched", ctx do
      state = %{ctx.state | batch_enabled: true, batch_size: 10, max_pending_messages: 2}

      {_from, state} = send_message(state, "a")
      {_from, state} = send_message(state, "b")

      assert state.batch.count == 2
      assert [] == published(), "neither has been published yet"

      {refused, {:noreply, _state}} = cast(state, "c")

      assert_replied(refused, {:error, :producer_queue_full})
    end

    test "accepts again once a send is acknowledged", ctx do
      state = %{ctx.state | max_pending_messages: 1}

      {_from, state} = send_message(state, "a")
      [sequence_id] = Map.keys(state.pending_frames)

      receipt = %Binary.CommandSendReceipt{sequence_id: sequence_id, message_id: message_id()}
      {:noreply, state} = Worker.handle_info({:send_receipts, [receipt]}, state)

      send_message(state, "b")
      assert [%{payload: "a"}, %{payload: "b"}] = published()
    end

    # Counting frames took a producer past its limit on one large message.
    test "counts a chunked message once, however many frames carry it", ctx do
      state = %{ctx.state | chunking_enabled: true, max_message_size: 8, max_pending_messages: 2}

      {_from, state} = send_message(state, String.duplicate("x", 40))

      assert map_size(state.pending_frames) == 5, "five frames"
      assert state.pending_messages == 1, "one message"

      send_message(state, "b")
      assert List.last(published()).payload == "b"
    end

    test "lets a send go again once its caller has been answered", ctx do
      {from, state} = send_message(ctx.state, "a")
      assert state.pending_messages == 1

      [sequence_id] = Map.keys(state.pending_frames)
      receipt = %Binary.CommandSendReceipt{sequence_id: sequence_id, message_id: message_id()}
      {:noreply, state} = Worker.handle_info({:send_receipts, [receipt]}, state)

      assert_replied(from, {:ok, message_id()})
      assert state.pending_messages == 0
    end

    test "does not count a send it refused outright", ctx do
      # Nothing is published, so nothing waits: the caller already has its error.
      state = %{ctx.state | chunking_enabled: true, max_message_size: 0, broker_max_message_size: 0}

      {refused, {:noreply, state}} = cast(state, "a")

      assert_replied(refused, {:error, :metadata_too_large})
      assert state.pending_messages == 0
    end

    test "carries as many as it likes when the limit is off", ctx do
      state = %{ctx.state | max_pending_messages: false}

      state = Enum.reduce(1..20, state, fn i, acc -> elem(send_message(acc, "msg-#{i}"), 1) end)

      assert map_size(state.pending_frames) == 20
    end
  end

  ## Helpers

  defp cast(state, payload) do
    from = {self(), make_ref()}

    send = {:send_message, payload, ProducerState.metadata(state, payload), from}

    {from, ProducerState.written(Worker.handle_cast(send, state))}
  end

  defp send_message(state, payload) do
    from = {self(), make_ref()}

    {:noreply, new_state} =
      ProducerState.written(
        Worker.handle_cast({:send_message, payload, ProducerState.metadata(state, payload), from}, state)
      )

    {from, new_state}
  end

  defp reject_oldest(state) do
    [sequence_id | _] = Enum.sort(Map.keys(state.pending_frames))
    error = %Binary.CommandSendError{sequence_id: sequence_id, error: :NotAllowedError, message: "not allowed"}
    {:noreply, new_state} = Worker.handle_info({:send_error, error, state.broker_pid}, state)

    new_state
  end

  # Waits for the producer's timer to come due, then hands it back as the producer would get it.
  defp expire(state) do
    assert_receive :expire_sends, 500
    {:noreply, new_state} = Worker.handle_info(:expire_sends, state)

    new_state
  end

  defp assert_replied({_pid, ref}, reply) do
    assert_received {^ref, ^reply}
  end

  defp receipt(state, sequence_id) do
    receipt = %Binary.CommandSendReceipt{sequence_id: sequence_id, message_id: message_id(sequence_id)}
    {:noreply, state} = Worker.handle_info({:send_receipts, [receipt]}, state)
    state
  end

  defp message_id(entry_id \\ 42), do: %Binary.MessageIdData{ledgerId: 7, entryId: entry_id, partition: -1}
end
