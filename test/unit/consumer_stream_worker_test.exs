defmodule Pulsar.Consumer.StreamWorkerTest do
  @moduledoc false
  use ExUnit.Case, async: true

  alias Pulsar.Consumer.Ack
  alias Pulsar.Consumer.Callback
  alias Pulsar.Consumer.StreamWorker
  alias Pulsar.Protocol
  alias Pulsar.Protocol.Binary.Pulsar.Proto, as: Binary
  alias Pulsar.Test.Support.BrokerStub
  alias Pulsar.Test.Support.Delivery

  @key_shared_buckets [%Binary.IntRange{start: 0, end: 0xFFFF}]

  defmodule ReportingCallback do
    @moduledoc false
    use Callback

    def handle_message(%{payload: "update"}, test), do: {:ok, {test, :updated}}
    def handle_message(%{payload: "finish"}, test), do: {:stop, :normal, {test, :finished}}
    def handle_message(%{payload: "fail"}, test), do: {:error, :processing_failed, test}

    def handle_message(message, {test, :updated}), do: handle_message(message, test)

    def handle_message(message, test) do
      send(test, {:handled, message.payload})
      {:ok, test}
    end

    def handle_info(message, test) do
      send(test, {:callback_info, message})
      {:noreply, test}
    end

    def terminate(reason, {test, state}), do: send(test, {:terminated, reason, state})
    def terminate(reason, test), do: send(test, {:terminated, reason})
  end

  defmodule ContinuationCallback do
    @moduledoc false
    use Callback

    def handle_message(_message, state), do: {:ok, state}

    def handle_info(:release, state), do: {:noreply, state, {:continue, :release}}

    def handle_continue(:release, test) do
      send(test, {:continued, :release})
      {:noreply, :continued}
    end
  end

  describe "a waiting worker" do
    test "attaches once its controller confirms the assignment" do
      state = worker_state(phase: :waiting, broker_pid: nil, ready: false)

      assert {:noreply, %{phase: :active}, {:continue, :attach}} = assignment(:assigned, state)
    end

    test "releases a revoked segment without ever subscribing" do
      state = worker_state(phase: :waiting, broker_pid: nil, ready: false)

      assert {:noreply, %{phase: :released}} = assignment(:revoked, state)
      worker = self()
      assert_receive {:segment_released, ^worker}
    end

    test "is not ready" do
      state = worker_state(phase: :waiting, broker_pid: nil)

      assert {:reply, false, ^state} = StreamWorker.handle_call(:ready?, self(), state)
    end
  end

  describe "an active worker" do
    test "is ready once its callback is initialized" do
      assert {:reply, true, _state} = StreamWorker.handle_call(:ready?, self(), worker_state(ready: true))
      assert {:reply, false, _state} = StreamWorker.handle_call(:ready?, self(), worker_state(ready: false))
    end

    test "carries on when told again that its segment is assigned" do
      state = worker_state()

      assert {:noreply, ^state} = assignment(:assigned, state)
    end

    test "releases at once a segment it had not subscribed to yet" do
      assert {:noreply, %{phase: :released}} = assignment(:revoked, worker_state(broker_pid: nil))
      assert_receive {:segment_released, _worker}
    end

    test "releases a revoked segment with nothing outstanding straight away" do
      assert {:noreply, %{phase: :draining}, {:continue, :release}} = assignment(:revoked, worker_state())
    end

    test "delivers every message of a batch and refills flow when the callback accepts them" do
      state = worker_state(acks: Ack.new(ack_type: :cumulative), flow_outstanding_permits: 2)
      delivery = delivery(batch_payload(["one", "two"]), num_messages_in_batch: 2)

      assert {:noreply, %{flow_outstanding_permits: 50}} = StreamWorker.handle_info(delivery, state)
      assert_received {:handled, "one"}
      assert_received {:handled, "two"}
      assert_received {:"$gen_cast", {:send_ack_with_receipt, _from, _request_id, ack}}
      assert {:ok, %Binary.CommandAck{ack_type: :Cumulative}} = Protocol.decode(ack)
      assert_received {:"$gen_cast", {:send_frame, flow}}
      assert {:ok, %Binary.CommandFlow{messagePermits: 50}} = Protocol.decode(flow)
    end

    test "stops at a callback failure before acknowledging a later message of the batch, acknowledging cumulatively" do
      state = worker_state(acks: Ack.new(ack_type: :cumulative))
      delivery = delivery(batch_payload(["fail", "second"]), num_messages_in_batch: 2)

      assert {:stop, {:stream_delivery_failed, :processing_failed}, _state} = StreamWorker.handle_info(delivery, state)
      refute_received {:handled, _payload}
      refute_received {:"$gen_cast", {:send_ack_with_receipt, _from, _request_id, _frame}}
    end

    test "stops at a callback failure before acknowledging a later message of the batch, acknowledging individually" do
      state = worker_state(acks: Ack.new(ack_type: :individual))
      delivery = delivery(batch_payload(["fail", "second"]), num_messages_in_batch: 2)

      assert {:stop, {:stream_delivery_failed, :processing_failed}, _state} = StreamWorker.handle_info(delivery, state)
      refute_received {:handled, _payload}
      refute_received {:"$gen_cast", {:send_ack_with_receipt, _from, _request_id, _frame}}
    end
  end

  describe "a worker whose segment's topic is gone" do
    test "tells its controller each time it finds it missing, and keeps asking for it", %{test: client} do
      BrokerStub.serve(client, self(),
        requests: %{Binary.CommandSubscribe => {:error, {:TopicNotFound, "Topic does not exist"}}}
      )

      state = worker_state(client: client, connection_slot: 0, broker_pid: nil, ready: false, initial_position: :latest)
      worker = self()

      assert {:noreply, %{phase: :active, broker_pid: nil} = state} = StreamWorker.handle_info(:subscribe_now, state)
      assert_receive {:segment_gone, ^worker}
      assert_receive {:retry_subscribe, wait} = retry

      assert {:noreply, _state} = StreamWorker.handle_info(retry, state)
      assert_receive {:segment_gone, ^worker}
      assert_receive {:retry_subscribe, longer} when longer > wait
    end

    test "says nothing to its controller about another refusal", %{test: client} do
      BrokerStub.serve(client, self(),
        requests: %{Binary.CommandSubscribe => {:error, {:ConsumerBusy, "Exclusive consumer is already connected"}}}
      )

      state = worker_state(client: client, connection_slot: 0, broker_pid: nil, ready: false, initial_position: :latest)

      assert {:noreply, _state} = StreamWorker.handle_info(:subscribe_now, state)
      assert_receive {:retry_subscribe, _wait}
      refute_received {:segment_gone, _worker}
    end
  end

  describe "a callback continuation" do
    test "is handed back to the callback's handle_continue/2, even when it names a worker step" do
      state = worker_state(callback_module: ContinuationCallback, callback_state: self())

      assert {:noreply, informed, {:continue, {:callback, :release}}} = StreamWorker.handle_info(:release, state)
      assert informed.callback_state == state.callback_state

      assert {:noreply, %{phase: :active, callback_state: :continued}} =
               StreamWorker.handle_continue({:callback, :release}, informed)

      assert_received {:continued, :release}
    end
  end

  test "acknowledges a corrupt delivery with a receipt, which a drain waits for" do
    state = worker_state(acks: Ack.new(ack_type: :individual))
    command = %Binary.CommandMessage{consumer_id: 1, message_id: %Binary.MessageIdData{ledgerId: 1, entryId: 1}}

    assert {:noreply, state} = StreamWorker.handle_info({:broker_message, Delivery.corrupt(command, "corrupt")}, state)
    assert_received {:"$gen_cast", {:send_ack_with_receipt, {_pid, ref}, _request_id, frame}}
    assert {:ok, %Binary.CommandAck{validation_error: :ChecksumMismatch}} = Protocol.decode(frame)

    assert {:noreply, %{phase: :draining} = state, :infinity} = assignment(:revoked, state)
    receipt = {:ok, %Binary.CommandAckResponse{}}
    assert {:noreply, _state, {:continue, :release}} = StreamWorker.handle_info({ref, receipt}, state)
  end

  test "eviction acknowledges the buffered chunk with a receipt without spending another permit" do
    state = worker_state(acks: Ack.new(ack_type: :individual), max_pending_chunked_messages: 1)
    first = delivery("first", uuid: "a", chunk_id: 0, num_chunks_from_msg: 2)
    {:broker_message, {command, bytes}} = delivery("second", uuid: "b", chunk_id: 0, num_chunks_from_msg: 2)
    second = {:broker_message, {put_in(command.message_id.entryId, 2), bytes}}

    {:noreply, state} = StreamWorker.handle_info(first, state)
    {:noreply, state} = StreamWorker.handle_info(second, state)
    assert state.flow_outstanding_permits == 98
    assert_received {:broker_message, incomplete}
    refute_received {:"$gen_cast", {:send_ack_with_receipt, _, _, _}}

    {:noreply, state} = StreamWorker.handle_info({:broker_message, incomplete}, %{state | flow_threshold: 98})
    assert state.flow_outstanding_permits == 98
    assert_received {:"$gen_cast", {:send_ack_with_receipt, _, _, frame}}
    refute_received {:"$gen_cast", {:send_ack_with_receipt, _, _, _}}

    assert {:ok, %Binary.CommandAck{message_id: [%{ledgerId: 1, entryId: 1}], validation_error: nil}} =
             Protocol.decode(frame)
  end

  test "an encoding failure stops a batch with the latest callback state" do
    state = worker_state(consumer_id: "invalid")
    delivery = delivery(batch_payload(["update", "second"]), num_messages_in_batch: 2)

    assert {:stop, {:stream_ack_failed, {:error, %Protox.EncodingError{}}} = reason, stopped} =
             StreamWorker.handle_info(delivery, state)

    refute_received {:handled, _payload}
    assert stopped.receipts == %{}
    StreamWorker.terminate(reason, stopped)
    assert_received {:terminated, ^reason, :updated}
  end

  test "a callback stop acknowledges its message before the worker stops" do
    assert {:stop, :normal, _stopped} = StreamWorker.handle_info(delivery("finish"), worker_state())
    assert_received {:"$gen_cast", {:send_ack_with_receipt, _from, _request_id, frame}}
    assert {:ok, %Binary.CommandAck{message_id: [%{ledgerId: 1, entryId: 1}]}} = Protocol.decode(frame)
  end

  test "an encoding failure preserves a callback's deliberate stop" do
    assert {:stop, :normal, stopped} = StreamWorker.handle_info(delivery("finish"), worker_state(consumer_id: "invalid"))
    StreamWorker.terminate(:normal, stopped)
    assert_received {:terminated, :normal, :finished}
    refute_received {_ref, {:error, _reason}}
  end

  test "a failed ACK for a skipped batch index stops before delivery" do
    state = worker_state(consumer_id: "invalid", acks: Ack.new(batch_index_ack_enabled: true))
    {:broker_message, {command, body}} = delivery(batch_payload(["skipped", "second"]), num_messages_in_batch: 2)
    message = {:broker_message, {%{command | ack_set: [0b10]}, body}}

    assert {:stop, {:stream_ack_failed, {:error, %Protox.EncodingError{}}}, _} =
             StreamWorker.handle_info(message, state)

    refute_received {:handled, _payload}
  end

  test "a drain stops and replies with the encoding error for a malformed stored id" do
    id = %Binary.MessageIdData{ledgerId: 1, entryId: 1}
    stored = %{id | partition: "invalid"}
    state = worker_state(acks: Ack.new(ack_type: :individual), pending: pending_deliveries([stored]))
    {:noreply, draining, :infinity} = assignment(:revoked, state)

    assert {:stop, {:stream_ack_failed, error}, error, stopped} =
             StreamWorker.handle_call({:ack, [id]}, self(), draining)

    assert {:error, %Protox.EncodingError{}} = error
    assert stopped.receipts == %{}
  end

  test "a broker refusal still stops a worker waiting for a receipt" do
    {:noreply, state} = StreamWorker.handle_info(delivery("one"), worker_state())
    assert_received {:"$gen_cast", {:send_ack_with_receipt, {_pid, ref}, _request_id, _frame}}
    refusal = {:error, :disconnected}
    assert {:stop, {:stream_ack_failed, ^refusal}, _state} = StreamWorker.handle_info({ref, refusal}, state)
  end

  describe "a draining worker" do
    test "delivers nothing more, acknowledges in delivery order, and closes once its acknowledgements are confirmed" do
      first = %Binary.MessageIdData{ledgerId: 1, entryId: 1}
      second = %Binary.MessageIdData{ledgerId: 1, entryId: 2}
      third = %Binary.MessageIdData{ledgerId: 1, entryId: 3}

      state =
        worker_state(
          bucket_ranges: @key_shared_buckets,
          acks: Ack.new(ack_type: :individual),
          pending: pending_deliveries([second, first, third])
        )

      assert {:noreply, %{phase: :draining} = state, :infinity} = assignment(:revoked, state)
      assert {:noreply, ^state} = StreamWorker.handle_info(delivery("prefetched"), state)
      refute_received {:handled, _payload}

      assert {:reply, :ok, state, :infinity} = StreamWorker.handle_call({:ack, [first]}, self(), state)
      assert_receive {:"$gen_cast", {:send_ack_with_receipt, {_pid, first_ref}, request_id, frame}}
      assert {:ok, %Binary.CommandAck{request_id: ^request_id} = command} = Protocol.decode(frame)
      assert command.ack_type == :Individual
      assert Enum.sort(command.message_id) == [first, second]

      assert {:reply, :ok, state, :infinity} = StreamWorker.handle_call({:ack, [third]}, self(), state)
      assert_receive {:"$gen_cast", {:send_ack_with_receipt, {_pid, second_ref}, _request_id, frame}}
      assert {:ok, %Binary.CommandAck{message_id: [^third]}} = Protocol.decode(frame)

      receipt = {:ok, %Binary.CommandAckResponse{}}
      assert {:noreply, state, :infinity} = StreamWorker.handle_info({first_ref, receipt}, state)
      assert {:noreply, _state, {:continue, :release}} = StreamWorker.handle_info({second_ref, receipt}, state)
    end

    test "finishes its drain when its segment is assigned again" do
      state =
        worker_state(phase: :draining, pending: pending_deliveries([%Binary.MessageIdData{ledgerId: 1, entryId: 1}]))

      assert {:noreply, ^state} = assignment(:assigned, state)
    end

    test "fails at a negative acknowledgement of a delivery still pending" do
      acknowledged = %Binary.MessageIdData{ledgerId: 1, entryId: 1}
      outstanding = %Binary.MessageIdData{ledgerId: 1, entryId: 2}
      state = worker_state(phase: :draining, pending: pending_deliveries([outstanding]))

      assert {:reply, :ok, ^state} = StreamWorker.handle_call({:nack, [acknowledged]}, self(), state)

      assert {:stop, {:stream_delivery_failed, :nack}, :ok, ^state} =
               StreamWorker.handle_call({:nack, [outstanding]}, self(), state)
    end
  end

  describe "a released worker" do
    test "has ended its callback, so nothing more reaches it and its removal cleans up nothing twice" do
      assert {:noreply, %{phase: :released} = state} = assignment(:revoked, worker_state(broker_pid: nil))
      assert_receive {:terminated, {:shutdown, :segment_released}}

      assert {:noreply, ^state} = StreamWorker.handle_info(:late, state)
      refute_received {:callback_info, :late}
      assert :ok = StreamWorker.terminate(:shutdown, state)
      refute_received {:terminated, :shutdown}
    end

    test "repeats that it is released to whichever controller asks, and is not ready" do
      state = worker_state(phase: :released, broker_pid: nil, controller: nil)

      assert {:noreply, %{phase: :released}} = assignment(:assigned, state)
      assert_receive {:segment_released, _worker}
      assert {:noreply, %{phase: :released}} = assignment(:revoked, state)
      assert_receive {:segment_released, _worker}
      assert {:reply, false, _state} = StreamWorker.handle_call(:ready?, self(), state)
    end

    test "ignores a subscription retry left over from before its release" do
      state = worker_state(phase: :released, broker_pid: nil)

      assert {:noreply, ^state} = StreamWorker.handle_info({:retry_subscribe, 100}, state)
      assert {:noreply, ^state} = StreamWorker.handle_info(:subscribe_now, state)
    end
  end

  describe "a failure report" do
    test "omits deliveries and callback state" do
      status = %{
        message: {:broker_message, "payload"},
        state: %{callback_state: "private state"},
        log: ["previous delivery"]
      }

      for failure <- [:stream_delivery_failed, :stream_ack_failed] do
        status = Map.put(status, :reason, {failure, :rejected})
        assert StreamWorker.format_status(status) == %{status | message: :redacted, state: :redacted, log: []}
      end
    end
  end

  defp worker_state(fields \\ []) do
    test = self()

    struct(
      %StreamWorker{
        topic: "segment://public/default/orders/0000-ffff-0",
        base_topic: "topic://public/default/orders",
        segment: 0,
        bucket_ranges: [],
        subscription_name: "orders",
        subscription_type: :exclusive,
        consumer_id: 1,
        callback_module: ReportingCallback,
        callback_state: test,
        broker_pid: test,
        controller: test,
        phase: :active,
        ready: true,
        acks: Ack.new(ack_type: :cumulative),
        flow_policy: :auto,
        flow_outstanding_permits: 100,
        flow_threshold: 0,
        flow_refill: 50,
        max_pending_chunked_messages: 10
      },
      fields
    )
  end

  defp assignment(status, state) do
    controller = self()
    StreamWorker.handle_info({:segment_assignment, status, controller}, state)
  end

  defp delivery(payload, metadata \\ []) do
    metadata =
      struct(Binary.MessageMetadata, [producer_name: "p", compression: :NONE, num_messages_in_batch: 0] ++ metadata)

    command = %Binary.CommandMessage{message_id: %Binary.MessageIdData{ledgerId: 1, entryId: 1}}
    {:broker_message, Delivery.message(command, metadata, IO.iodata_to_binary(payload))}
  end

  defp batch_payload(payloads) do
    for payload <- payloads, into: <<>> do
      metadata =
        Binary.encode(Binary.SingleMessageMetadata, %Binary.SingleMessageMetadata{payload_size: byte_size(payload)})

      <<byte_size(metadata)::32, metadata::binary, payload::binary>>
    end
  end

  defp pending_deliveries(message_ids) do
    for {message_id, delivery_order} <- Enum.with_index(message_ids), into: %{} do
      {Ack.cursor_position(message_id), {delivery_order, message_id}}
    end
  end
end
