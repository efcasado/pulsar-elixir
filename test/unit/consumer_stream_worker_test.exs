defmodule Pulsar.Consumer.StreamWorkerTest do
  @moduledoc false
  use ExUnit.Case, async: true

  alias Pulsar.Consumer.Ack
  alias Pulsar.Consumer.StreamWorker
  alias Pulsar.Protocol.Binary.Pulsar.Proto, as: Binary

  defmodule Reporting do
    @moduledoc false
    use Pulsar.Consumer.Callback

    def handle_message(%{payload: "fail"}, pid), do: {:error, :processing_failed, pid}

    def handle_message(message, pid) do
      send(pid, {:handled, message.payload})
      {:ok, pid}
    end

    def handle_info(message, pid) do
      send(pid, {:callback_info, message})
      {:noreply, pid}
    end

    def terminate(reason, pid), do: send(pid, {:terminated, reason})
  end

  @shared [%Binary.IntRange{start: 0, end: 0xFFFF}]

  # Acknowledgements go to the broker as casts, so the test process can stand in for one.
  defp worker(fields \\ []) do
    struct(
      %StreamWorker{
        topic: "segment://public/default/orders/0000-ffff-0",
        base_topic: "topic://public/default/orders",
        segment: 0,
        bucket_ranges: [],
        subscription_name: "orders",
        subscription_type: :exclusive,
        consumer_id: 1,
        callback_module: Reporting,
        callback_state: self(),
        broker_pid: self(),
        controller: self(),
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

  defp delivery(payload, opts \\ []) do
    metadata = struct(Binary.MessageMetadata, [producer_name: "p", compression: :NONE, num_messages_in_batch: 0] ++ opts)
    command = %Binary.CommandMessage{message_id: %Binary.MessageIdData{ledgerId: 1, entryId: 1}}
    {:broker_message, {command, metadata, IO.iodata_to_binary(payload), nil}}
  end

  defp batch_payload(payloads) do
    payloads
    |> Enum.map(fn payload ->
      metadata = Binary.SingleMessageMetadata.encode(%Binary.SingleMessageMetadata{payload_size: byte_size(payload)})
      <<byte_size(metadata)::32, metadata::binary, payload::binary>>
    end)
    |> IO.iodata_to_binary()
  end

  defp pending(ids) do
    ids |> Enum.with_index() |> Map.new(fn {id, sequence} -> {Ack.cursor_position(id), {sequence, id}} end)
  end

  defp assignment(status, state), do: StreamWorker.handle_info({:segment_assignment, status, self()}, state)

  describe "a waiting worker" do
    test "attaches once its controller confirms the assignment" do
      state = worker(phase: :waiting, broker_pid: nil, ready: false)
      assert {:noreply, %{phase: :active}, {:continue, :attach}} = assignment(:assigned, state)
    end

    test "releases a revoked segment without ever subscribing" do
      state = worker(phase: :waiting, broker_pid: nil, ready: false)
      assert {:noreply, %{phase: :released}} = assignment(:revoked, state)
      assert_receive {:segment_released, pid} when pid == self()
    end

    test "is not ready" do
      state = worker(phase: :waiting, broker_pid: nil)
      assert {:reply, false, ^state} = StreamWorker.handle_call(:ready?, self(), state)
    end
  end

  describe "an active worker" do
    test "is ready once its callback is initialized" do
      assert {:reply, true, _state} = StreamWorker.handle_call(:ready?, self(), worker())
      assert {:reply, false, _state} = StreamWorker.handle_call(:ready?, self(), worker(ready: false))
    end

    test "carries on when told again that its segment is assigned" do
      state = worker()
      assert {:noreply, ^state} = assignment(:assigned, state)
    end

    test "releases at once a segment it had not subscribed to yet" do
      assert {:noreply, %{phase: :released}} = assignment(:revoked, worker(broker_pid: nil))
      assert_receive {:segment_released, _pid}
    end

    test "releases a revoked segment with nothing outstanding straight away" do
      assert {:noreply, %{phase: :draining}, {:continue, :release}} = assignment(:revoked, worker())
    end

    test "stops at an explicit callback failure before acknowledging a later batch message" do
      for ack_type <- [:cumulative, :individual] do
        state = worker(acks: Ack.new(ack_type: ack_type))
        payload = batch_payload(["fail", "second"])

        assert {:stop, {:stream_delivery_failed, :processing_failed}, _state} =
                 StreamWorker.handle_info(delivery(payload, num_messages_in_batch: 2), state)

        refute_received {:handled, _payload}
        refute_received {:"$gen_cast", {:send_ack_with_receipt, _from, _command}}
      end
    end
  end

  describe "a draining worker" do
    test "delivers nothing more and closes once its acknowledgements are confirmed" do
      first = %Binary.MessageIdData{ledgerId: 1, entryId: 1}
      second = %{first | entryId: 2}
      third = %{first | entryId: 3}

      state =
        worker(bucket_ranges: @shared, acks: Ack.new(ack_type: :individual), pending: pending([second, first, third]))

      assert {:noreply, %{phase: :draining} = state, :infinity} = assignment(:revoked, state)
      assert {:noreply, ^state} = StreamWorker.handle_info(delivery("prefetched"), state)
      refute_received {:handled, _payload}

      # A bucket-shared segment acknowledges in delivery order, one message at a time.
      assert {:reply, :ok, state, :infinity} = StreamWorker.handle_call({:ack, [first]}, self(), state)
      assert_receive {:"$gen_cast", {:send_ack_with_receipt, {_pid, first_ref}, command}}
      assert command.ack_type == :Individual
      assert Enum.sort(command.message_id) == [first, second]

      assert {:reply, :ok, state, :infinity} = StreamWorker.handle_call({:ack, [third]}, self(), state)
      assert_receive {:"$gen_cast", {:send_ack_with_receipt, {_pid, second_ref}, %{message_id: [^third]}}}

      receipt = {:ok, %Binary.CommandAckResponse{}}
      assert {:noreply, state, :infinity} = StreamWorker.handle_info({first_ref, receipt}, state)
      assert {:noreply, _state, {:continue, :release}} = StreamWorker.handle_info({second_ref, receipt}, state)
    end

    test "finishes its drain when its segment is assigned again" do
      state = worker(phase: :draining, pending: pending([%Binary.MessageIdData{ledgerId: 1, entryId: 1}]))
      assert {:noreply, ^state} = assignment(:assigned, state)
    end

    test "fails at a negative acknowledgement of a delivery still pending" do
      outstanding = %Binary.MessageIdData{ledgerId: 1, entryId: 2}
      acknowledged = %{outstanding | entryId: 1}
      state = worker(phase: :draining, pending: pending([outstanding]))

      assert {:reply, :ok, ^state} = StreamWorker.handle_call({:nack, [acknowledged]}, self(), state)

      assert {:stop, {:stream_delivery_failed, :nack}, :ok, ^state} =
               StreamWorker.handle_call({:nack, [outstanding]}, self(), state)
    end
  end

  describe "releasing" do
    test "ends the callback before the controller removes the worker" do
      assert {:noreply, %{phase: :released} = state} = assignment(:revoked, worker(broker_pid: nil))
      assert_receive {:terminated, {:shutdown, :segment_released}}

      # Nothing more reaches the callback, and its removal runs no second cleanup.
      assert {:noreply, ^state} = StreamWorker.handle_info(:late, state)
      refute_received {:callback_info, :late}
      assert :ok = StreamWorker.terminate(:shutdown, state)
      refute_received {:terminated, :shutdown}
    end
  end

  describe "a released worker" do
    test "repeats that it is released to whichever controller asks, and is not ready" do
      state = worker(phase: :released, broker_pid: nil, controller: nil)

      for status <- [:assigned, :revoked] do
        assert {:noreply, %{phase: :released}} = assignment(status, state)
        assert_receive {:segment_released, _pid}
      end

      assert {:reply, false, _state} = StreamWorker.handle_call(:ready?, self(), state)
    end

    test "ignores a subscription retry left over from before its release" do
      state = worker(phase: :released, broker_pid: nil)
      assert {:noreply, ^state} = StreamWorker.handle_info({:retry_subscribe, 100, :infinity}, state)
      assert {:noreply, ^state} = StreamWorker.handle_info(:subscribe_now, state)
    end
  end

  test "omits deliveries and callback state from failure reports" do
    status = %{
      message: {:broker_message, "payload"},
      state: %{callback_state: "private state"},
      log: ["previous delivery"],
      reason: {:stream_delivery_failed, :rejected}
    }

    assert StreamWorker.format_status(status) == %{status | message: :redacted, state: :redacted, log: []}
  end
end
