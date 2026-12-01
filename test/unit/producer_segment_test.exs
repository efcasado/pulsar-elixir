defmodule Pulsar.Producer.SegmentTest do
  @moduledoc false
  use ExUnit.Case, async: true

  import Pulsar.Test.Support.BrokerStub, only: [published: 0]

  alias Pulsar.Producer.Worker
  alias Pulsar.Protocol.Binary.Pulsar.Proto, as: Binary
  alias Pulsar.Test.Support.BrokerStub
  alias Pulsar.Test.Support.ProducerState

  setup do
    broker = start_supervised!({BrokerStub, self()})
    %{broker: broker, state: ProducerState.new(broker, segment: 0, client: :no_such_client)}
  end

  describe "a sealed segment's worker" do
    test "answers what the broker stored, hands back the rest unanswered, and says so", ctx do
      {stored, state} = send_message(ctx.state, "stored")
      {kept, state} = send_message(state, "kept")
      [%{metadata: %{sequence_id: sequence_id}}, _kept] = published()

      receipt = %Binary.CommandSendReceipt{sequence_id: sequence_id, message_id: message_id()}
      send(self(), {:send_receipt, receipt})

      state = seal(state)
      assert_receive {:broker_request, %Binary.CommandCloseProducer{producer_id: id}} when id == state.producer_id
      assert_receive {:broker_cast, {:forget_producer, _id}}
      assert_replied(stored, {:ok, message_id()})
      refute_replied(kept)

      worker = self()
      assert_received {:handed_back, ^worker}
      assert %{sealed: true, ready: false, broker_pid: nil, pending_frames: frames, pending_messages: 0} = state
      assert frames == %{}
    end

    test "leaves what it was batching unanswered", ctx do
      state = %{ctx.state | batch_enabled: true, batch_size: 10, entry_bucket_splits: []}
      {from, state} = send_message(state, "batched")
      assert published() == []

      state = seal(state)
      assert %{batch: [], batched: 0, batch_started_at: nil, pending_messages: 0} = state
      refute_replied(from)
    end

    test "answers a refusal that reached it while it was away, rather than hand that send back", ctx do
      {refused, state} = send_message(ctx.state, "refused")
      [%{metadata: %{sequence_id: sequence_id}}] = published()
      state = %{state | broker_pid: nil, reconnecting: true}

      error = %Binary.CommandSendError{sequence_id: sequence_id, error: :NotAllowedError, message: "no"}
      send(self(), {:send_error, error})

      _state = seal(state)
      assert_replied(refused, {:error, {:NotAllowedError, "no"}})
      assert_received {:handed_back, _worker}
    end

    test "while it waits to register again after a send error, closes its producer on the connection it stays registered with",
         ctx do
      {stored, state} = send_message(ctx.state, "stored")
      {kept, state} = send_message(state, "kept")
      [%{metadata: %{sequence_id: stored_id}}, %{metadata: %{sequence_id: failed_id}}] = published()

      error = %Binary.CommandSendError{sequence_id: failed_id, error: :PersistenceError, message: "storage down"}
      {:noreply, state} = Worker.handle_info({:send_error, error}, state)
      assert %{broker_pid: nil, reconnecting: true} = state

      # Answered by the broker ahead of the close.
      send(self(), {:send_receipt, %Binary.CommandSendReceipt{sequence_id: stored_id, message_id: message_id()}})

      state = seal(state)
      assert_received {:broker_request, %Binary.CommandCloseProducer{producer_id: id}} when id == state.producer_id
      assert_receive {:broker_cast, {:forget_producer, _id}}
      assert_replied(stored, {:ok, message_id()})
      refute_replied(kept)
      assert_received {:handed_back, _worker}
      assert state.registered_on == nil
    end

    test "says again that it has handed back, when told again", ctx do
      state = seal(ctx.state)
      assert_received {:handed_back, _worker}
      assert_receive {:broker_request, %Binary.CommandCloseProducer{}}

      _state = seal(state)
      assert_received {:handed_back, _worker}
      refute_received {:broker_request, _command}
    end

    test "does not register again on a timer set before the seal", ctx do
      state = seal(ctx.state)
      assert {:noreply, ^state} = Worker.handle_info({:retry_register, 0, :infinity}, state)
      assert {:noreply, ^state} = :register_now |> Worker.handle_info(state) |> continue()
    end

    test "answers a send error that reaches it before it closes its producer", ctx do
      {refused, state} = send_message(ctx.state, "refused")
      [%{metadata: %{sequence_id: sequence_id}}] = published()

      error = %Binary.CommandSendError{sequence_id: sequence_id, error: :NotAllowedError, message: "no"}
      send(self(), {:send_error, error})

      _state = seal(state)
      assert_replied(refused, {:error, {:NotAllowedError, "no"}})
    end

    test "counts a send's timeout from when its router first took it", ctx do
      taken_at = System.monotonic_time(:millisecond) - 5_000
      message = {:send_message, "routed", [], {self(), make_ref()}, taken_at}
      {:noreply, state} = Worker.handle_cast(message, ctx.state)

      assert [{_sequence_id, {_callers, _metadata, ^taken_at, _frame}}] = Map.to_list(state.pending_frames)
    end

    test "does not send what its router has already answered for running out of time", ctx do
      from = {self(), make_ref()}
      taken_at = System.monotonic_time(:millisecond) - 2_000

      {:noreply, _state} =
        Worker.handle_cast({:send_message, "overdue", [], from, taken_at}, %{ctx.state | send_timeout: 1_000})

      assert published() == []
      assert_replied(from, {:error, :send_timeout})
    end

    test "moves its timer earlier for a send its router took before the others" do
      broker = start_supervised!({BrokerStub, self()}, id: :rearm)
      state = ProducerState.new(broker, segment: 0, client: :no_such_client, send_timeout: 30_000)
      {_fresh, state} = send_message(state, "fresh")
      assert Process.read_timer(state.send_timeout_timer) > 29_000

      taken_at = System.monotonic_time(:millisecond) - 29_950
      {:noreply, state} = Worker.handle_cast({:send_message, "older", [], {self(), make_ref()}, taken_at}, state)
      assert Process.read_timer(state.send_timeout_timer) <= 50
    end

    test "keeps a send its segment refused for being sealed", ctx do
      {from, state} = send_message(ctx.state, "refused")
      [%{metadata: %{sequence_id: sequence_id}}] = published()

      error = %Binary.CommandSendError{sequence_id: sequence_id, error: :TopicTerminatedError, message: "sealed"}
      assert {:noreply, ^state} = Worker.handle_info({:send_error, error}, state)
      refute_replied(from)
    end
  end

  describe "a segment's worker before it first registers" do
    setup ctx do
      %{state: %{ctx.state | ready: false, broker_pid: nil}}
    end

    test "encodes what it is sent only once registered, after what the broker stored", ctx do
      {from, state} = send_message(ctx.state, "early")
      assert published() == []
      assert state.pending_messages == 1

      # Registering under a name the broker knows tells it the sequence ids already used.
      state = registered(%{state | sequence_id: 41}, ctx.broker)
      assert [%{payload: "early", metadata: %{sequence_id: 42}}] = published()
      assert state.waiting == []
      assert state.pending_messages == 1
      refute_replied(from)
    end

    test "answers what it was sent once its send timeout has passed", ctx do
      {from, state} = send_message(%{ctx.state | send_timeout: 1_000}, "early")
      state = %{state | waiting: Enum.map(state.waiting, fn {p, o, f, taken_at} -> {p, o, f, taken_at - 1_000} end)}

      {:noreply, state} = Worker.handle_info(:expire_sends, state)
      assert_replied(from, {:error, :send_timeout})
      assert state.waiting == [] and state.pending_messages == 0
    end

    test "answers instead of sending what ran out of time before it registered", ctx do
      from = {self(), make_ref()}
      taken_at = System.monotonic_time(:millisecond) - 2_000
      message = {:send_message, "overdue", [], from, taken_at}
      {:noreply, state} = Worker.handle_cast(message, %{ctx.state | send_timeout: 1_000})

      _state = registered(state, ctx.broker)
      assert published() == []
      assert_replied(from, {:error, :send_timeout})
    end

    test "leaves what it was sent unanswered when its segment is sealed", ctx do
      {from, state} = send_message(ctx.state, "early")
      state = seal(state)
      assert state.waiting == []
      assert_received {:handed_back, _worker}
      refute_replied(from)
    end
  end

  test "a partition's worker answers a send its topic refused for being terminated", ctx do
    {from, state} = send_message(%{ctx.state | segment: nil}, "refused")
    [%{metadata: %{sequence_id: sequence_id}}] = published()

    error = %Binary.CommandSendError{sequence_id: sequence_id, error: :TopicTerminatedError, message: "terminated"}
    {:noreply, _state} = Worker.handle_info({:send_error, error}, state)
    assert_replied(from, {:error, {:TopicTerminatedError, "terminated"}})
  end

  # The test process stands in for the router.
  defp seal(state) do
    {:noreply, state} = Worker.handle_info({:segment_sealed, self()}, state)
    state
  end

  defp continue({:noreply, state, {:continue, continue}}), do: Worker.handle_continue(continue, state)

  defp registered(state, broker) do
    state = %{state | broker_pid: broker, ready: true}
    {:noreply, state, {:continue, :start_batch_timer}} = Worker.handle_continue(:monitor_broker, state)
    state
  end

  defp send_message(state, payload) do
    from = {self(), make_ref()}
    {:noreply, state} = Worker.handle_cast({:send_message, payload, [], from}, state)
    {from, state}
  end

  defp assert_replied({_pid, ref}, reply), do: assert_received({^ref, ^reply})
  defp refute_replied({_pid, ref}), do: refute_received({^ref, _reply})

  defp message_id, do: %Binary.MessageIdData{ledgerId: 7, entryId: 42, partition: -1}
end
