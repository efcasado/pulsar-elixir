defmodule Pulsar.Producer.ReconnectTest do
  @moduledoc false
  use ExUnit.Case, async: true

  import Pulsar.Test.Support.BrokerStub, only: [published: 0]

  alias Pulsar.Producer.Worker
  alias Pulsar.Protocol.Binary.Pulsar.Proto, as: Binary
  alias Pulsar.Test.Support.BrokerStub
  alias Pulsar.Test.Support.ProducerState

  def forward(_event, _measurements, metadata, pid), do: send(pid, {:disconnected, metadata.reason})

  setup do
    broker = start_supervised!({BrokerStub, self()})
    handler = {__MODULE__, make_ref()}
    :ok = :telemetry.attach(handler, [:pulsar, :producer, :disconnected], &__MODULE__.forward/4, self())
    on_exit(fn -> :telemetry.detach(handler) end)

    # An unknown client, so that registering again cannot reach a broker.
    %{broker: broker, state: ProducerState.new(broker, client: :no_such_client)}
  end

  describe "losing its broker" do
    test "registers again when the broker closes the producer", ctx do
      close = %Binary.CommandCloseProducer{producer_id: ctx.state.producer_id}

      assert {:noreply, state, {:continue, :register_producer}} =
               Worker.handle_info({:broker_message, close}, ctx.state)

      assert %{broker_pid: nil, ready: false, reconnecting: true} = state
      assert_receive {:broker_cast, {:forget_producer, id}} when id == ctx.state.producer_id
      assert_received {:disconnected, :broker_close_requested}
    end

    test "registers again when its connection reconnects", ctx do
      event = {:EXIT, ctx.broker, :broker_disconnected}
      assert {:noreply, %{reconnecting: true}, {:continue, :register_producer}} = Worker.handle_info(event, ctx.state)
      assert_received {:disconnected, :broker_disconnected}
    end

    test "registers again when its connection goes down" do
      broker = spawn(fn -> :ok end)
      ref = Process.monitor(broker)
      state = ProducerState.new(broker, broker_monitor: ref)

      assert_receive {:DOWN, ^ref, :process, ^broker, _reason} = down
      assert {:noreply, %{reconnecting: true}, {:continue, :register_producer}} = Worker.handle_info(down, state)
    end

    test "keeps a send that reaches it before it hears its connection went down" do
      broker = spawn(fn -> :ok end)
      ref = Process.monitor(broker)
      assert_receive {:DOWN, ^ref, :process, ^broker, _reason}
      state = ProducerState.new(broker)

      {{_pid, ref}, state} = send_message(state, "late")
      assert map_size(state.pending_frames) == 1
      refute_received {^ref, _reply}
    end

    test "ignores a connection it has already left", ctx do
      state = %{ctx.state | broker_pid: nil, reconnecting: true}
      assert {:noreply, ^state} = Worker.handle_info({:EXIT, spawn(fn -> :ok end), :broker_disconnected}, state)
    end
  end

  describe "a send error" do
    test "about a batch answers every caller in it, though the broker names the batch's last", ctx do
      state = %{ctx.state | batch_enabled: true, batch_size: 2}
      {first, state} = send_message(state, "a")
      {second, state} = send_message(state, "b")
      [%{command: %{sequence_id: 1, highest_sequence_id: 2}}] = published()

      error = %Binary.CommandSendError{sequence_id: 2, error: :NotAllowedError, message: "not allowed"}
      {:noreply, state} = Worker.handle_info({:send_error, error}, state)

      assert_replied(first, {:error, {:NotAllowedError, "not allowed"}})
      assert_replied(second, {:error, {:NotAllowedError, "not allowed"}})
      assert state.pending_frames == %{}
    end

    test "from a broker that could not store the send registers again, keeping what it had not had acknowledged",
         ctx do
      {stored, state} = send_message(ctx.state, "stored")
      {_failed, state} = send_message(state, "failed")
      [%{metadata: %{sequence_id: stored_id}}, %{metadata: %{sequence_id: failed_id}}] = published()

      # Already on its way when the error comes: a send the broker did store.
      send(self(), {:send_receipt, %Binary.CommandSendReceipt{sequence_id: stored_id, message_id: message_id()}})

      error = %Binary.CommandSendError{sequence_id: failed_id, error: :PersistenceError, message: "storage down"}
      {:noreply, state} = Worker.handle_info({:send_error, error}, state)

      producer_id = ctx.state.producer_id
      assert_receive {:broker_request, %Binary.CommandCloseProducer{producer_id: ^producer_id}}
      assert_receive {:broker_cast, {:forget_producer, ^producer_id}}
      assert_received {:disconnected, {:send_error, :PersistenceError}}
      assert_replied(stored, {:ok, message_id()})
      refute_received {_ref, {:error, _reason}}

      assert %{broker_pid: nil, reconnecting: true} = state
      assert Map.keys(state.pending_frames) == [failed_id]
      assert_receive :register_now, 1_000
    end

    # The broker may still be closing it, and would answer the same producer id with that producer.
    @tag timeout: 15_000
    test "from such a broker registers under a new producer id when the close times out, and sends under it",
         ctx do
      {_from, state} = send_message(ctx.state, "pending")
      [%{metadata: %{sequence_id: sequence_id}}] = published()

      silent = spawn_link(fn -> receive do: (:never -> :ok) end)
      error = %Binary.CommandSendError{sequence_id: sequence_id, error: :PersistenceError, message: "storage down"}
      {:noreply, state} = Worker.handle_info({:send_error, error}, %{state | broker_pid: silent})

      refute state.producer_id == ctx.state.producer_id
      assert state.reconnecting

      _state = registered(state, ctx.broker)
      assert [%{command: command, metadata: %{sequence_id: ^sequence_id}}] = published()
      assert command.producer_id == state.producer_id
    end

    test "a chunk the broker stores starts the wait over", ctx do
      state = %{ctx.state | chunking_enabled: true, max_message_size: 8, send_error_backoff: 500}
      {_from, state} = send_message(state, String.duplicate("x", 24))
      [first_chunk | _rest] = published()

      state = receipt(state, first_chunk.metadata.sequence_id)
      assert state.send_error_backoff == 0
    end

    test "from such a broker, while it is already away, changes nothing", ctx do
      state = %{ctx.state | broker_pid: nil, reconnecting: true}
      error = %Binary.CommandSendError{sequence_id: 1, error: :PersistenceError, message: "storage down"}

      assert {:noreply, ^state} = Worker.handle_info({:send_error, error}, state)
    end

    test "from such a broker waits longer each time, and starts over once it stores something", ctx do
      error = %Binary.CommandSendError{sequence_id: 1, error: :PersistenceError, message: "storage down"}
      {_from, state} = send_message(ctx.state, "a")
      published()

      {:noreply, state} = Worker.handle_info({:send_error, error}, state)
      first_wait = state.send_error_backoff

      state = registered(state, ctx.broker)
      [%{metadata: %{sequence_id: sequence_id}}] = published()
      {:noreply, state} = Worker.handle_info({:send_error, %{error | sequence_id: sequence_id}}, state)
      assert state.send_error_backoff > first_wait

      state = state |> registered(ctx.broker) |> receipt(sequence_id)
      assert state.send_error_backoff == 0
    end
  end

  describe "while registering again" do
    test "takes sends and holds them, then sends everything again in order", ctx do
      {first, state} = send_message(ctx.state, "before")
      assert [%{payload: "before"}] = published()

      state = disconnect(state, ctx.broker)
      {second, state} = send_message(state, "during")
      assert published() == []
      assert map_size(state.pending_frames) == 2

      state = registered(state, ctx.broker)
      assert [%{payload: "before", metadata: m1}, %{payload: "during", metadata: m2}] = published()
      assert m1.sequence_id < m2.sequence_id
      refute state.reconnecting

      # The broker answers what was sent again as it would have answered the first sends.
      state = receipt(state, m1.sequence_id)
      _state = receipt(state, m2.sequence_id)
      assert_replied(first, {:ok, message_id()})
      assert_replied(second, {:ok, message_id()})
    end

    test "waits for exclusive access before sending again", ctx do
      {_from, state} = send_message(ctx.state, "before")
      published()

      state = disconnect(state, ctx.broker)
      state = registered(%{state | registration_request_id: 9}, ctx.broker, ready: false)
      assert published() == []

      success = %Binary.CommandProducerSuccess{request_id: 9, producer_name: state.producer_name, producer_ready: true}
      {:noreply, state} = Worker.handle_info({:broker_message, success}, state)
      assert [%{payload: "before"}] = published()
      refute state.reconnecting
    end

    test "does not send again a chunk the broker has acknowledged", ctx do
      state = %{ctx.state | chunking_enabled: true, max_message_size: 8}
      {_from, state} = send_message(state, String.duplicate("x", 24))
      [first_chunk | _rest] = published()

      state = state |> receipt(first_chunk.metadata.sequence_id) |> disconnect(ctx.broker) |> registered(ctx.broker)

      resent = published()
      assert length(resent) == 2
      refute Enum.any?(resent, &(&1.metadata.sequence_id == first_chunk.metadata.sequence_id))
      refute state.reconnecting
    end

    test "answers a frame the new broker refuses and sends the rest" do
      # The stub refuses the second publish it sees: the first message, sent again.
      broker = start_supervised!({BrokerStub, {self(), [1]}}, id: :refusing)
      state = ProducerState.new(broker, client: :no_such_client)

      {first, state} = send_message(state, "before")
      published()
      state = disconnect(state, broker)
      {second, state} = send_message(state, "during")

      state = registered(state, broker)
      assert [%{payload: "during", metadata: %{sequence_id: sequence_id}}] = published()
      assert_replied(first, {:error, :message_too_large})

      _state = receipt(state, sequence_id)
      assert_replied(second, {:ok, message_id()})
    end

    test "answers a send that ran out of time while it registered, rather than sending it", ctx do
      state = %{ctx.state | send_timeout: 20}
      {from, state} = send_message(state, "before")
      published()

      # Taken long enough ago to be past its deadline by the time the producer has registered.
      state = disconnect(state, ctx.broker)
      state = %{state | pending_frames: Map.new(state.pending_frames, &backdate/1)}
      state = registered(state, ctx.broker)

      assert published() == []
      assert_replied(from, {:error, :send_timeout})
      assert state.pending_frames == %{}
    end

    test "does not send again the chunks the broker had stored", ctx do
      state = %{ctx.state | chunking_enabled: true, max_message_size: 8}

      # Stored whole: answered as a send the broker discarded as already stored.
      {from, whole} = send_message(state, String.duplicate("x", 24))
      chunks = published()
      last = List.last(chunks).metadata.sequence_id

      whole = whole |> disconnect(ctx.broker) |> registered(ctx.broker, persisted: last)
      assert published() == []
      assert_replied(from, {:ok, :deduplicated})
      assert whole.pending_frames == %{}

      # Stored in part: only the chunks it had not stored go out again. With no message id for the
      # stored chunk, the message is answered as one the broker had already stored.
      {from, partial} = send_message(state, String.duplicate("y", 24))
      [first | _rest] = published()
      partial = partial |> disconnect(ctx.broker) |> registered(ctx.broker, persisted: first.metadata.sequence_id)

      resent = published()
      assert length(resent) == 2
      refute Enum.any?(resent, &(&1.metadata.sequence_id == first.metadata.sequence_id))

      _partial = Enum.reduce(resent, partial, &receipt(&2, &1.metadata.sequence_id))
      assert_replied(from, {:ok, :deduplicated})
    end

    test "answers each chunked message stored whole once", ctx do
      state = %{ctx.state | chunking_enabled: true, max_message_size: 8}
      {first, state} = send_message(state, String.duplicate("a", 24))
      {second, state} = send_message(state, String.duplicate("b", 24))
      last = published() |> List.last() |> get_in([:metadata, Access.key(:sequence_id)])

      state = state |> disconnect(ctx.broker) |> registered(ctx.broker, persisted: last)

      assert published() == []
      # Each answered once, though every one of its chunks was settled.
      for {_pid, ref} = from <- [first, second] do
        assert_replied(from, {:ok, :deduplicated})
        refute_received {^ref, _reply}
      end

      assert state.pending_messages == 0
    end

    test "tells every waiting caller why once it cannot register", ctx do
      {first, state} = send_message(ctx.state, "before")
      state = disconnect(state, ctx.broker)
      {second, state} = send_message(state, "during")

      gone = System.monotonic_time(:millisecond) - 1
      assert {:stop, :no_broker_available, state} = Worker.handle_info({:retry_register, 0, gone}, state)

      assert_replied(first, {:error, :no_broker_available})
      assert_replied(second, {:error, :no_broker_available})
      assert state.pending_frames == %{}
      assert state.pending_messages == 0
    end
  end

  ## Helpers

  defp send_message(state, payload) do
    from = {self(), make_ref()}
    {:noreply, state} = Worker.handle_cast({:send_message, payload, [], from}, state)
    {from, state}
  end

  defp disconnect(state, broker) do
    {:noreply, state, {:continue, :register_producer}} =
      Worker.handle_info({:EXIT, broker, :broker_disconnected}, state)

    state
  end

  # Stands in for registering again on `broker`, which ends in the producer monitoring it.
  defp registered(state, broker, opts \\ []) do
    state = %{
      state
      | broker_pid: broker,
        ready: Keyword.get(opts, :ready, true),
        persisted_sequence_id: Keyword.get(opts, :persisted, -1)
    }

    {:noreply, state, {:continue, :start_batch_timer}} = Worker.handle_continue(:monitor_broker, state)
    state
  end

  defp receipt(state, sequence_id) do
    receipt = %Binary.CommandSendReceipt{sequence_id: sequence_id, message_id: message_id()}
    {:noreply, state} = Worker.handle_info({:send_receipt, receipt}, state)
    state
  end

  defp backdate({sequence_id, {callers, metadata, sent_at, frame}}),
    do: {sequence_id, {callers, metadata, sent_at - 1_000, frame}}

  defp assert_replied({_pid, ref}, reply), do: assert_received({^ref, ^reply})

  defp message_id, do: %Binary.MessageIdData{ledgerId: 7, entryId: 42, partition: -1}
end
