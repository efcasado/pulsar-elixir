defmodule Pulsar.Producer.SegmentTest do
  @moduledoc false
  use ExUnit.Case, async: true

  import Pulsar.Test.Support.BrokerStub, only: [published: 0]

  alias Pulsar.Producer.Worker
  alias Pulsar.Protocol.Binary.Pulsar.Proto, as: Binary
  alias Pulsar.Test.Support.BrokerStub
  alias Pulsar.Test.Support.ProducerState

  @message_id %Binary.MessageIdData{ledgerId: 7, entryId: 42, partition: -1}

  setup do
    broker = start_supervised!({BrokerStub, self()})
    %{broker: broker, state: ProducerState.new(broker, segment: 0, client: :no_such_client)}
  end

  describe "a segment's worker" do
    test "counts a send's timeout from when its router first took it", %{state: state} do
      taken_at = System.monotonic_time(:millisecond) - 5_000

      {:noreply, state} =
        ProducerState.written(
          Worker.handle_cast(
            {:send_message, "routed", ProducerState.metadata(state, "routed"), {self(), make_ref()}, taken_at, :new},
            state
          )
        )

      assert [%{taken_at: ^taken_at}] = Map.values(state.pending_frames)
    end

    test "answers an overdue routed send with a timeout even when the queue is full", %{state: state} do
      {_pending, state} = send_message(%{state | send_timeout: 1_000, max_pending_messages: 1}, "pending")
      from = {self(), make_ref()}
      taken_at = System.monotonic_time(:millisecond) - 2_000

      {:noreply, ^state} =
        ProducerState.written(
          Worker.handle_cast(
            {:send_message, "overdue", ProducerState.metadata(state, "overdue"), from, taken_at, :new},
            state
          )
        )

      assert [%{payload: "pending"}] = published()
      assert_replied(from, {:error, :send_timeout})
    end

    test "moves its timer earlier for a send its router took before the others", %{state: state} do
      {_fresh, state} = send_message(%{state | send_timeout: 30_000}, "fresh")
      assert Process.read_timer(state.send_timeout_timer) > 29_000

      taken_at = System.monotonic_time(:millisecond) - 29_950

      {:noreply, state} =
        ProducerState.written(
          Worker.handle_cast(
            {:send_message, "older", ProducerState.metadata(state, "older"), {self(), make_ref()}, taken_at, :accepted},
            state
          )
        )

      assert Process.read_timer(state.send_timeout_timer) <= 50
    end

    test "takes a send its router had accepted even at its pending limit, but refuses a new one", %{state: state} do
      {_pending, state} = send_message(%{state | max_pending_messages: 1}, "pending")

      {accepted, state} = route(state, "accepted", :accepted)
      {refused, state} = route(state, "refused", :new)

      assert [%{payload: "pending"}, %{payload: "accepted"}] = published()
      assert state.pending_messages == 2
      refute_replied(accepted)
      assert_replied(refused, {:error, :producer_queue_full})
    end

    test "keeps a send its segment refused for being sealed, to hand it back", %{state: state} do
      {from, state} = send_message(state, "refused")
      [%{metadata: %{sequence_id: sequence_id}}] = published()
      error = %Binary.CommandSendError{sequence_id: sequence_id, error: :TopicTerminatedError, message: "sealed"}

      assert {:noreply, ^state} = Worker.handle_info({:send_error, error, state.broker_pid}, state)
      refute_replied(from)
    end
  end

  describe "a sealed segment's worker" do
    test "answers what the broker stored, hands back the rest unanswered, and says so", %{state: state} do
      {stored, state} = send_message(state, "stored")
      {kept, state} = send_message(state, "kept")
      [%{metadata: %{sequence_id: stored_sequence_id}}, _kept] = published()
      receipt = %Binary.CommandSendReceipt{sequence_id: stored_sequence_id, message_id: @message_id}
      send(self(), {:send_receipts, [receipt]})

      state = seal(state)

      producer_id = state.producer_id
      assert_receive {:broker_request, %Binary.CommandCloseProducer{producer_id: ^producer_id}}
      assert_receive {:broker_cast, {:forget_producer, _id}}
      assert_replied(stored, {:ok, @message_id})
      refute_replied(kept)
      worker = self()
      assert_received {:handed_back, ^worker}
      assert %{phase: :sealed, broker_pid: nil, pending_messages: 0} = state
      assert state.pending_frames == %{}
    end

    test "leaves what it was batching unanswered", %{state: state} do
      state = %{state | batch_enabled: true, batch_size: 10, entry_bucket_splits: []}
      {from, state} = send_message(state, "batched")
      assert published() == []

      state = seal(state)

      assert %{batch: %{messages: [], count: 0, started_at: nil}, pending_messages: 0} = state
      refute_replied(from)
    end

    test "answers a send error that reaches it before it closes its producer", %{state: state} do
      {refused, state} = send_message(state, "refused")
      [%{metadata: %{sequence_id: sequence_id}}] = published()

      error = %Binary.CommandSendError{sequence_id: sequence_id, error: :NotAllowedError, message: "no"}
      send(self(), {:send_error, error, state.broker_pid})

      seal(state)

      assert_replied(refused, {:error, {:NotAllowedError, "no"}})
    end

    test "answers a refusal that reached it while it was away, rather than hand that send back", %{state: state} do
      {refused, state} = send_message(state, "refused")
      [%{metadata: %{sequence_id: sequence_id}}] = published()
      error = %Binary.CommandSendError{sequence_id: sequence_id, error: :NotAllowedError, message: "no"}
      send(self(), {:send_error, error, state.broker_pid})
      state = %{state | broker_pid: nil, phase: :reconnecting}

      seal(state)

      assert_replied(refused, {:error, {:NotAllowedError, "no"}})
      assert_received {:handed_back, _worker}
    end

    test "closes its producer on the connection it is still registered with, while waiting to register again",
         %{state: state} do
      {stored, state} = send_message(state, "stored")
      {kept, state} = send_message(state, "kept")
      [%{metadata: %{sequence_id: stored_sequence_id}}, %{metadata: %{sequence_id: failed_sequence_id}}] = published()

      error = %Binary.CommandSendError{sequence_id: failed_sequence_id, error: :PersistenceError, message: "storage down"}
      {:noreply, state} = Worker.handle_info({:send_error, error, state.broker_pid}, state)
      assert %{broker_pid: nil, phase: :reconnecting} = state
      receipt = %Binary.CommandSendReceipt{sequence_id: stored_sequence_id, message_id: @message_id}
      send(self(), {:send_receipts, [receipt]})

      state = seal(state)

      producer_id = state.producer_id
      assert_received {:broker_request, %Binary.CommandCloseProducer{producer_id: ^producer_id}}
      assert_receive {:broker_cast, {:forget_producer, _id}}
      assert_replied(stored, {:ok, @message_id})
      refute_replied(kept)
      assert_received {:handed_back, _worker}
      assert state.registered_on == nil
    end

    test "says again that it has handed back, when told again", %{state: state} do
      state = seal(state)
      assert_received {:handed_back, _worker}
      assert_receive {:broker_request, %Binary.CommandCloseProducer{}}

      seal(state)

      assert_received {:handed_back, _worker}
      refute_received {:broker_request, _command}
    end

    test "does not register again on a timer set before the seal", %{state: state} do
      state = seal(state)

      assert {:noreply, ^state} = Worker.handle_info({:retry_register, 0}, state)
      assert {:noreply, ^state, {:continue, next}} = Worker.handle_info(:register_now, state)
      assert {:noreply, ^state} = Worker.handle_continue(next, state)
    end
  end

  describe "a segment's worker before it first registers" do
    setup %{state: state} do
      %{state: %{state | phase: :starting, broker_pid: nil}}
    end

    test "publishes what it is sent once registered, numbered after the sequence ids the broker has",
         %{state: state, broker: broker} do
      {from, state} = send_message(state, "early")
      assert published() == []
      assert state.pending_messages == 1

      state = registered(%{state | sequence_id: 41}, broker)

      assert [%{payload: "early", metadata: %{sequence_id: 42}}] = published()
      assert state.waiting == []
      assert state.pending_messages == 1
      refute_replied(from)
    end

    test "keeps what its router had accepted over its pending limit, and publishes all of it once registered",
         %{state: state, broker: broker} do
      state = %{state | max_pending_messages: 1}
      {_first, state} = route(state, "first", :accepted)
      {_second, state} = route(state, "second", :accepted)
      {refused, state} = route(state, "refused", :new)
      assert_replied(refused, {:error, :producer_queue_full})

      state = registered(state, broker)

      assert [%{payload: "first"}, %{payload: "second"}] = published()
      assert state.pending_messages == 2

      receipt = %Binary.CommandSendReceipt{sequence_id: 1, message_id: @message_id}
      {:noreply, state} = Worker.handle_info({:send_receipts, [receipt]}, state)
      {refused, state} = route(state, "still full", :new)
      assert_replied(refused, {:error, :producer_queue_full})

      {:noreply, state} = Worker.handle_info({:send_receipts, [%{receipt | sequence_id: 2}]}, state)
      route(state, "next", :new)
      assert [%{payload: "next"}] = published()
    end

    test "answers what it was sent once its send timeout has passed", %{state: state} do
      {from, state} = send_message(%{state | send_timeout: 1_000}, "early")
      aged = for {payload, opts, from, taken_at} <- state.waiting, do: {payload, opts, from, taken_at - 1_000}

      {:noreply, state} = Worker.handle_info(:expire_sends, %{state | waiting: aged})

      assert_replied(from, {:error, :send_timeout})
      assert state.waiting == []
      assert state.pending_messages == 0
    end

    test "answers instead of sending what ran out of time before it registered", %{state: state, broker: broker} do
      ref = :telemetry_test.attach_event_handlers(self(), [[:pulsar, :producer, :send, :timeout]])
      on_exit(fn -> :telemetry.detach(ref) end)

      {from, %{topic: topic} = state} = send_message(%{state | send_timeout: 1_000}, "early")
      aged = for {payload, opts, from, taken_at} <- state.waiting, do: {payload, opts, from, taken_at - 1_000}

      state = registered(%{state | waiting: aged}, broker)

      assert published() == []
      assert state.pending_messages == 0
      assert_replied(from, {:error, :send_timeout})
      assert_received {[:pulsar, :producer, :send, :timeout], ^ref, %{count: 1}, %{topic: ^topic, sequence_id: nil}}
    end

    test "leaves what it was sent unanswered when its segment is sealed", %{state: state} do
      {from, state} = send_message(state, "early")

      state = seal(state)

      assert state.waiting == []
      assert_received {:handed_back, _worker}
      refute_replied(from)
    end
  end

  describe "a partition's worker" do
    test "answers a send its topic refused for being terminated", %{state: state} do
      {from, state} = send_message(%{state | segment: nil}, "refused")
      [%{metadata: %{sequence_id: sequence_id}}] = published()
      error = %Binary.CommandSendError{sequence_id: sequence_id, error: :TopicTerminatedError, message: "terminated"}

      {:noreply, _state} = Worker.handle_info({:send_error, error, state.broker_pid}, state)

      assert_replied(from, {:error, {:TopicTerminatedError, "terminated"}})
    end
  end

  defp send_message(state, payload) do
    from = {self(), make_ref()}

    {:noreply, state} =
      ProducerState.written(
        Worker.handle_cast({:send_message, payload, ProducerState.metadata(state, payload), from}, state)
      )

    {from, state}
  end

  defp route(state, payload, admission) do
    from = {self(), make_ref()}

    {:noreply, state} =
      ProducerState.written(
        Worker.handle_cast(
          {:send_message, payload, ProducerState.metadata(state, payload), from, System.monotonic_time(:millisecond),
           admission},
          state
        )
      )

    {from, state}
  end

  defp seal(state) do
    router = self()
    {:noreply, state} = Worker.handle_info({:segment_sealed, router}, state)
    state
  end

  defp registered(state, broker) do
    {:noreply, state, {:continue, :start_batch_timer}} =
      ProducerState.written(Worker.handle_continue({:registered, true}, %{state | broker_pid: broker}))

    state
  end

  defp assert_replied({_pid, ref}, reply), do: assert_received({^ref, ^reply})
  defp refute_replied({_pid, ref}), do: refute_received({^ref, _reply})
end
