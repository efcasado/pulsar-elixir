defmodule Pulsar.Producer.ReconnectTest do
  @moduledoc false
  use ExUnit.Case, async: true

  import ExUnit.CaptureLog
  import Pulsar.Test.Support.BrokerStub, only: [published: 0]

  alias Pulsar.Broker
  alias Pulsar.Producer.Options
  alias Pulsar.Producer.Worker
  alias Pulsar.Protocol.Binary.Pulsar.Proto, as: Binary
  alias Pulsar.Test.Support.BrokerStub
  alias Pulsar.Test.Support.ProducerState
  alias Pulsar.Test.Support.Utils

  # These tests run the worker in the test process, so an event from another process is another test's.
  def forward(_event, _measurements, metadata, pid) do
    if self() == pid, do: send(pid, {:disconnected, metadata.reason})
  end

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
               Worker.handle_info({:broker_message, close, ctx.broker}, ctx.state)

      assert %{broker_pid: nil, phase: :reconnecting} = state
      assert_receive {:broker_cast, {:forget_producer, id}} when id == ctx.state.producer_id
      assert_received {:disconnected, :broker_close_requested}
    end

    test "ignores a close forwarded by a connection it is not attached to", ctx do
      old_connection = %Broker{registrations: %{ctx.state.producer_id => {:producer, self(), make_ref()}}}
      close = %Binary.CommandCloseProducer{producer_id: ctx.state.producer_id}
      capture_log(fn -> Broker.connected(:internal, {:command, close}, old_connection) end)
      assert_received forwarded

      state = ctx.state
      assert {:noreply, ^state} = Worker.handle_info(forwarded, state)

      :sys.get_state(ctx.broker)
      refute_received {:broker_cast, {:forget_producer, _producer_id}}
    end

    test "registers again when its connection reconnects", ctx do
      event = {:EXIT, ctx.broker, :broker_disconnected}
      assert {:noreply, %{phase: :reconnecting}, {:continue, :register_producer}} = Worker.handle_info(event, ctx.state)
      assert_received {:disconnected, :broker_disconnected}
    end

    test "registers again when its connection goes down" do
      broker = spawn(fn -> :ok end)
      ref = Process.monitor(broker)
      state = ProducerState.new(broker, broker_monitor: ref)

      assert_receive {:DOWN, ^ref, :process, ^broker, _reason} = down
      assert {:noreply, %{phase: :reconnecting}, {:continue, :register_producer}} = Worker.handle_info(down, state)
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
      state = %{ctx.state | broker_pid: nil, phase: :reconnecting}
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
      {:noreply, state} = Worker.handle_info({:send_error, error, ctx.broker}, state)

      assert_replied(first, {:error, {:NotAllowedError, "not allowed"}})
      assert_replied(second, {:error, {:NotAllowedError, "not allowed"}})
      assert state.pending_frames == %{}
    end

    test "from a broker that could not store the send registers again under the same producer id, keeping what it had not had acknowledged",
         ctx do
      {stored, state} = send_message(ctx.state, "stored")
      {_failed, state} = send_message(state, "failed")
      [%{metadata: %{sequence_id: stored_id}}, %{metadata: %{sequence_id: failed_id}}] = published()

      error = %Binary.CommandSendError{sequence_id: failed_id, error: :PersistenceError, message: "storage down"}
      {:noreply, state} = Worker.handle_info({:send_error, error, ctx.broker}, state)

      assert_received {:disconnected, {:send_error, :PersistenceError}}
      refute_received {:broker_cast, {:forget_producer, _producer_id}}
      assert %{broker_pid: nil, phase: :reconnecting} = state

      assert_receive :register_now, 1_000

      # Still on its way when the error came, and reaching it while it registers: a send the broker
      # did store, which it answers rather than send again.
      send(self(), {:send_receipt, %Binary.CommandSendReceipt{sequence_id: stored_id, message_id: message_id()}})
      _state = registered(state, ctx.broker)
      refute_received {:broker_request, %Binary.CommandCloseProducer{}}
      assert_replied(stored, {:ok, message_id()})
      assert [%{command: command, metadata: %{sequence_id: ^failed_id}}] = published()
      assert command.producer_id == ctx.state.producer_id
    end

    test "from such a broker closes its producer on that connection once it has registered on another", ctx do
      left = start_supervised!({BrokerStub, tagging(:left)}, id: :left)
      {stored, state} = send_message(ProducerState.new(left, client: :no_such_client), "stored")
      {_failed, state} = send_message(state, "failed")
      [stored_id, failed_id] = state.pending_frames |> Map.keys() |> Enum.sort()

      error = %Binary.CommandSendError{sequence_id: failed_id, error: :PersistenceError, message: "storage down"}
      {:noreply, state} = Worker.handle_info({:send_error, error, left}, state)
      send(left, {:send_receipt, %Binary.CommandSendReceipt{sequence_id: stored_id, message_id: message_id()}})
      _state = registered(state, ctx.broker)

      producer_id = state.producer_id
      assert_receive {:left, {:broker_request, %Binary.CommandCloseProducer{producer_id: ^producer_id}}}
      assert_receive {:left, {:broker_cast, {:forget_producer, ^producer_id}}}
      assert_replied(stored, {:ok, message_id()})
      assert [%{metadata: %{sequence_id: ^failed_id}}] = published()

      :sys.get_state(ctx.broker)
      refute_received {:broker_request, %Binary.CommandCloseProducer{}}
      refute_received {:broker_cast, {:forget_producer, _producer_id}}
    end

    @tag :capture_log
    test "from such a broker, which then fences it off for good, closes its producer there and answers what it stored",
         ctx do
      fence = {:ProducerFenced, "Topic epoch has already moved. Current epoch: 1, Producer epoch: 0"}
      broker = serving(ctx.test, create: {:error, fence})
      {stored, state} = send_message(ProducerState.new(broker, client: ctx.test, connection_slot: 0), "stored")
      {failed, state} = send_message(state, "failed")
      [stored_id, failed_id] = state.pending_frames |> Map.keys() |> Enum.sort()

      error = %Binary.CommandSendError{sequence_id: failed_id, error: :PersistenceError, message: "storage down"}
      {:noreply, state} = Worker.handle_info({:send_error, error, broker}, state)
      send(broker, {:send_receipt, %Binary.CommandSendReceipt{sequence_id: stored_id, message_id: message_id()}})
      {held, state} = send_message(state, "held")
      assert {:noreply, %{phase: {:fenced, ^fence}}} = Worker.handle_info({:retry_register, 0}, state)

      producer_id = state.producer_id
      assert_receive {:serving, {:broker_request, %Binary.CommandCloseProducer{producer_id: ^producer_id}}}
      assert_receive {:serving, {:broker_cast, {:forget_producer, ^producer_id}}}
      assert_replied(stored, {:ok, message_id()})
      assert_replied(failed, {:error, fence})
      assert_replied(held, {:error, fence})
    end

    test "from such a broker, which then refuses to register it, still answers what it stored", ctx do
      broker = serving(ctx.test, create: {:error, {:ServiceNotReady, "Namespace bundle is being unloaded"}})
      {stored, state} = send_message(ProducerState.new(broker, client: ctx.test, connection_slot: 0), "stored")
      {_failed, state} = send_message(state, "failed")
      [stored_id, failed_id] = state.pending_frames |> Map.keys() |> Enum.sort()

      error = %Binary.CommandSendError{sequence_id: failed_id, error: :PersistenceError, message: "storage down"}
      {:noreply, state} = Worker.handle_info({:send_error, error, broker}, state)
      send(broker, {:send_receipt, %Binary.CommandSendReceipt{sequence_id: stored_id, message_id: message_id()}})
      {:noreply, state} = Worker.handle_info({:retry_register, 0}, state)
      _state = registered(state, ctx.broker)

      assert_replied(stored, {:ok, message_id()})
      assert [%{metadata: %{sequence_id: ^failed_id}}] = published()
    end

    test "a chunk the broker stores starts the wait over", ctx do
      state = %{ctx.state | chunking_enabled: true, max_message_size: 8, send_error_backoff: 500}
      {_from, state} = send_message(state, String.duplicate("x", 24))
      [first_chunk | _rest] = published()

      state = receipt(state, first_chunk.metadata.sequence_id)
      assert state.send_error_backoff == 0
    end

    test "from such a broker, while it is already away, changes nothing", ctx do
      state = %{ctx.state | broker_pid: nil, phase: :reconnecting}
      error = %Binary.CommandSendError{sequence_id: 1, error: :PersistenceError, message: "storage down"}

      assert {:noreply, ^state} = Worker.handle_info({:send_error, error, ctx.broker}, state)
    end

    test "from a connection it is not attached to changes nothing", ctx do
      old_connection = %Broker{registrations: %{ctx.state.producer_id => {:producer, self(), make_ref()}}}

      error = %Binary.CommandSendError{
        producer_id: ctx.state.producer_id,
        sequence_id: 1,
        error: :PersistenceError,
        message: "storage down"
      }

      assert :keep_state_and_data = Broker.connected(:internal, {:command, error}, old_connection)
      assert_received forwarded

      state = ctx.state
      assert {:noreply, ^state} = Worker.handle_info(forwarded, state)
      refute_received {:disconnected, _reason}
    end

    test "from such a broker waits longer each time, and starts over once it stores something", ctx do
      error = %Binary.CommandSendError{sequence_id: 1, error: :PersistenceError, message: "storage down"}
      {_from, state} = send_message(ctx.state, "a")
      published()

      {:noreply, state} = Worker.handle_info({:send_error, error, ctx.broker}, state)
      first_wait = state.send_error_backoff

      state = registered(state, ctx.broker)
      [%{metadata: %{sequence_id: sequence_id}}] = published()
      {:noreply, state} = Worker.handle_info({:send_error, %{error | sequence_id: sequence_id}, ctx.broker}, state)
      assert state.send_error_backoff > first_wait

      state = state |> registered(ctx.broker) |> receipt(sequence_id)
      assert state.send_error_backoff == 0
    end
  end

  describe "while registering again" do
    test "replays the original iodata for singles, batches, compressed sends and chunks", ctx do
      payload = :binary.copy("x", 1024)

      for {opts, count} <- [
            {[], 1},
            {[batch_enabled: true, batch_size: 1], 1},
            {[compression: :zlib], 1},
            {[batch_enabled: true, batch_size: 1, compression: :zlib], 1},
            {[chunking_enabled: true, max_message_size: 512], 2}
          ] do
        {_from, state} = send_message(struct!(ctx.state, opts), payload)
        assert_received {:published, frames}
        assert length(frames) == count
        for frame <- frames, do: assert(match?([header, _payload] when is_binary(header), frame))

        state |> disconnect(ctx.broker) |> registered(ctx.broker)
        assert_received {:published, ^frames}
      end
    end

    test "a partial batch and a waiting send release large parent binaries on disconnect", ctx do
      payload = binary_part(:binary.copy("x", 4_000_000), 100, 1024)
      opts = [partition_key: payload, properties: %{payload => [payload, [payload]]}]
      send = {:send_message, payload, opts, {self(), make_ref()}}
      state = %{ctx.state | batch_enabled: true, send_timeout: false}
      {:noreply, state} = Worker.handle_cast(send, state)
      state = disconnect(state, ctx.broker)
      {:noreply, state} = Worker.handle_cast(send, state)

      assert [{message, _from}] = state.batch.messages
      assert [{waiting, waiting_opts, _from, _taken_at}] = state.waiting

      for {body, fields} <- [{message.payload, message}, {waiting, waiting_opts}] do
        assert [{key, [value, [nested]]}] = Map.to_list(fields[:properties])

        for part <- [body, fields[:partition_key], key, value, nested] do
          assert part == payload
          assert :binary.referenced_byte_size(part) == byte_size(payload)
        end
      end
    end

    test "keeps a pending send when the connection is killed during topic lookup", ctx do
      {from, state} = send_message(ctx.state, "pending")
      [%{metadata: %{sequence_id: id}}] = published()
      state = disconnect(%{state | client: ctx.test, connection_slot: 0}, ctx.broker)

      connection = BrokerStub.serve(ctx.test, self(), [])
      Utils.report_lookups(client: ctx.test, success: false)
      :sys.suspend(connection)
      :erlang.trace(connection, true, [:receive])

      attempt =
        Task.async(fn ->
          assert {:noreply, state} = Worker.handle_continue(:register_producer, state)
          assert_receive {:retry_register, _wait}, 1_000
          state
        end)

      assert_receive {:trace, ^connection, :receive, {:"$gen_call", _, {:send_request, _, _}}}
      Process.exit(connection, :kill)

      assert_receive {:lookup, pid} when pid == attempt.pid
      state = attempt |> Task.await() |> registered(ctx.broker)
      assert [%{payload: "pending", metadata: %{sequence_id: ^id}}] = published()
      receipt(state, id)
      assert_replied(from, {:ok, message_id()})
    end

    test "takes sends and holds them, then sends everything again in order", ctx do
      {first, state} = send_message(ctx.state, "before")
      assert [%{payload: "before"}] = published()

      state = disconnect(state, ctx.broker)
      {second, state} = send_message(state, "during")
      assert published() == []
      assert state.pending_messages == 2

      state = registered(state, ctx.broker)
      assert [%{payload: "before", metadata: m1}, %{payload: "during", metadata: m2}] = published()
      assert m1.sequence_id < m2.sequence_id
      assert state.phase == :ready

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
      {:noreply, state} = ProducerState.written(Worker.handle_info({:broker_message, success}, state))
      assert [%{payload: "before"}] = published()
      assert state.phase == :ready
    end

    test "treats omitted producer success defaults as ready with no stored sequence", ctx do
      state = disconnect(ctx.state, ctx.broker)
      state = registered(%{state | registration_request_id: 9}, ctx.broker, ready: false)
      success = %Binary.CommandProducerSuccess{request_id: 9, producer_name: state.producer_name}

      {:noreply, state} = ProducerState.written(Worker.handle_info({:broker_message, success}, state))

      assert state.phase == :ready
      assert state.sequence_id == 0
    end

    test "applies omitted defaults to the registration response", ctx do
      response = %Binary.CommandProducerSuccess{request_id: 9, producer_name: "registered"}
      broker = serving(ctx.test, requests: %{Binary.CommandProducer => {:ok, response}})
      state = ProducerState.new(broker, client: ctx.test, connection_slot: 0, phase: :starting)

      assert {:noreply, state, {:continue, {:registered, true}}} =
               Worker.handle_continue(:register_producer, state)

      assert state.producer_name == "registered"
      assert state.sequence_id == 0
      assert state.persisted_sequence_id == -1
    end

    test "numbers the sends it took meanwhile after what another producer of its name stored", ctx do
      {_from, state} = send_message(ctx.state, "before")
      published()

      state = disconnect(state, ctx.broker)
      {_from, state} = send_message(state, "during")
      state = registered(%{state | registration_request_id: 9}, ctx.broker, ready: false)

      success = %Binary.CommandProducerSuccess{request_id: 9, producer_ready: true, last_sequence_id: 10}
      {:noreply, _state} = ProducerState.written(Worker.handle_info({:broker_message, success}, state))

      assert [
               %{payload: "before", metadata: %{sequence_id: 1}},
               %{payload: "during", metadata: %{sequence_id: 11}}
             ] = published()
    end

    test "numbers a batch that came due meanwhile after what another producer of its name stored", ctx do
      {_from, state} = send_message(%{ctx.state | batch_enabled: true}, "batched")
      state = disconnect(state, ctx.broker)
      {:noreply, state} = ProducerState.written(Worker.handle_info(:flush_batch, state))
      state = registered(%{state | registration_request_id: 9}, ctx.broker, ready: false)

      success = %Binary.CommandProducerSuccess{request_id: 9, producer_ready: true, last_sequence_id: 10}
      {:noreply, state} = ProducerState.written(Worker.handle_info({:broker_message, success}, state))
      {:noreply, _state} = ProducerState.written(Worker.handle_info(:flush_batch, state))

      assert [%{metadata: %{sequence_id: 11}}] = published()
    end

    test "keeps its sends and takes more when it loses its broker again while queued", ctx do
      {_from, state} = send_message(ctx.state, "before")
      published()

      state = state |> disconnect(ctx.broker) |> registered(ctx.broker, ready: false) |> disconnect(ctx.broker)
      {_from, state} = send_message(state, "during")

      registered(state, ctx.broker)
      assert [%{payload: "before"}, %{payload: "during"}] = published()
    end

    test "keeps its sends and asks again when the broker drops it from the queue", ctx do
      {{_pid, ref}, state} = send_message(ctx.state, "before")
      published()

      state = disconnect(state, ctx.broker)
      state = registered(%{state | registration_request_id: 9}, ctx.broker, ready: false)

      dropped = %Binary.CommandError{request_id: 9, error: :ProducerFenced, message: "Fenced out"}
      {:noreply, state} = Worker.handle_info({:broker_message, dropped}, state)

      producer_id = state.producer_id
      assert_receive {:broker_cast, {:forget_producer, ^producer_id}}
      assert_receive {:retry_register, _wait}, 1_000
      refute_received {^ref, _reply}
      assert state.phase == :reconnecting
      assert state.pending_messages == 1
    end

    test "ignores a refusal for a queued registration it has since left", ctx do
      state = registered(%{ctx.state | registration_request_id: 9, phase: :starting}, ctx.broker, ready: false)
      state = disconnect(state, ctx.broker)

      dropped = %Binary.CommandError{request_id: 9, error: :ProducerFenced, message: "Fenced out"}
      assert {:noreply, ^state} = Worker.handle_info({:broker_message, dropped}, state)
    end

    test "ignores an error for another producer's request", ctx do
      state = %{ctx.state | registration_request_id: 9, phase: :starting}
      error = %Binary.CommandError{request_id: 10, error: :ProducerFenced, message: "Fenced out"}

      assert {:noreply, ^state} = Worker.handle_info({:broker_message, error}, state)
    end

    test "does not send again a chunk the broker has acknowledged", ctx do
      state = %{ctx.state | chunking_enabled: true, max_message_size: 8}
      {_from, state} = send_message(state, String.duplicate("x", 24))
      [first_chunk | _rest] = published()

      state = state |> receipt(first_chunk.metadata.sequence_id) |> disconnect(ctx.broker) |> registered(ctx.broker)

      resent = published()
      assert length(resent) == 2
      refute Enum.any?(resent, &(&1.metadata.sequence_id == first_chunk.metadata.sequence_id))
      assert state.phase == :ready
    end

    test "answers a frame too large for the new broker and sends the rest", ctx do
      {first, state} = send_message(ctx.state, String.duplicate("x", 500))
      published()
      state = disconnect(state, ctx.broker)
      {second, state} = send_message(state, "during")

      state = registered(%{state | broker_max_message_size: 200}, ctx.broker)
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

    test "reports a send it took meanwhile that ran out of time", ctx do
      ref = :telemetry_test.attach_event_handlers(self(), [[:pulsar, :producer, :send, :timeout]])
      on_exit(fn -> :telemetry.detach(ref) end)
      %{topic: topic} = state = %{ctx.state | send_timeout: 0}

      {from, state} = state |> disconnect(ctx.broker) |> send_message("during")
      {:noreply, state} = Worker.handle_info(:expire_sends, state)

      assert_replied(from, {:error, :send_timeout})
      assert_received {[:pulsar, :producer, :send, :timeout], ^ref, %{count: 1}, %{topic: ^topic, sequence_id: nil}}
      assert state.pending_messages == 0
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

    test "sends every chunk again after it queued, though another producer of its name used their ids", ctx do
      state = %{ctx.state | chunking_enabled: true, max_message_size: 8}
      {_from, state} = send_message(state, String.duplicate("x", 24))
      published()
      state = disconnect(state, ctx.broker)
      state = registered(%{state | registration_request_id: 9}, ctx.broker, ready: false)

      success = %Binary.CommandProducerSuccess{request_id: 9, producer_ready: true, last_sequence_id: 2}
      {:noreply, _state} = ProducerState.written(Worker.handle_info({:broker_message, success}, state))

      assert [1, 2, 3] = Enum.map(published(), & &1.metadata.sequence_id)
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

    test "answers every send with its fence once the broker has fenced it off for good", ctx do
      fenced = {:ProducerFenced, "Topic epoch has already moved. Current epoch: 1, Producer epoch: 0"}
      state = %{ctx.state | broker_pid: nil, phase: {:fenced, fenced}}

      {from, _state} = send_message(state, "late")
      assert_replied(from, {:error, fenced})
    end

    test "forgets a connection that refused it", ctx do
      serving(ctx.test, create: {:error, {:ServiceNotReady, "Namespace bundle is being unloaded"}})
      state = disconnect(%{ctx.state | client: ctx.test, connection_slot: 0}, ctx.broker)

      {:noreply, _state} = Worker.handle_info({:retry_register, 0}, state)

      producer_id = state.producer_id
      assert_receive {:serving, {:broker_call, {:register_producer, ^producer_id}}}
      assert_receive {:serving, {:broker_request, %Binary.CommandProducer{producer_access_mode: :Shared}}}
      assert_receive {:serving, {:broker_cast, {:forget_producer, ^producer_id}}}
    end

    test "keeps its sends and asks again while it cannot register", ctx do
      {{_pid, first}, state} = send_message(ctx.state, "before")
      state = disconnect(state, ctx.broker)
      {{_pid, second}, state} = send_message(state, "during")

      assert {:noreply, state} = Worker.handle_info({:retry_register, 0}, state)

      assert_receive {:retry_register, _wait}, 1_000
      refute_received {^first, _reply}
      refute_received {^second, _reply}
      assert state.pending_messages == 2
    end
  end

  describe "a producer queued for its topic for the first time" do
    setup ctx do
      %{state: registered(%{ctx.state | registration_request_id: 9, phase: :starting}, ctx.broker, ready: false)}
    end

    test "numbers its sends after what the broker stored while it queued", %{state: state} do
      success = %Binary.CommandProducerSuccess{request_id: 9, producer_ready: true, last_sequence_id: 41}
      {:noreply, state} = ProducerState.written(Worker.handle_info({:broker_message, success}, state))

      {_from, _state} = send_message(state, "first")
      assert [%{metadata: %{sequence_id: 42}}] = published()
    end

    test "still refuses sends once it has lost its broker and queued again", %{state: state, broker: broker} do
      state = disconnect(state, broker)
      {from, state} = send_message(state, "disconnected")
      assert_replied(from, {:error, :not_ready})

      state = registered(state, broker, ready: false)
      {from, _state} = send_message(state, "queued again")
      assert_replied(from, {:error, :not_ready})
    end
  end

  describe "a restarted worker" do
    test "asks with the epoch its predecessor was given once its queued registration succeeded", ctx do
      success = %Binary.CommandProducerSuccess{request_id: 7, producer_ready: true, topic_epoch: 3}

      {:noreply, _state} =
        ProducerState.written(Worker.handle_info({:broker_message, success}, %{ctx.state | registration_request_id: 7}))

      opts =
        [topic: ctx.state.topic, access_mode: :wait_for_exclusive]
        |> Options.validate!()
        |> Keyword.put(:kept_epoch, ctx.state.kept_epoch)

      assert {:ok, %{topic_epoch: 3}, {:continue, :register_producer}} = Worker.init(opts)
    end
  end

  ## Helpers

  defp serving(client, opts), do: BrokerStub.serve(client, tagging(:serving), opts)

  defp tagging(tag) do
    test = self()
    spawn_link(fn -> relay(test, tag) end)
  end

  defp relay(test, tag) do
    receive do
      message -> send(test, {tag, message})
    end

    relay(test, tag)
  end

  defp send_message(state, payload) do
    from = {self(), make_ref()}
    {:noreply, state} = ProducerState.written(Worker.handle_cast({:send_message, payload, [], from}, state))
    {from, state}
  end

  defp disconnect(state, broker) do
    {:noreply, state, {:continue, :register_producer}} =
      Worker.handle_info({:EXIT, broker, :broker_disconnected}, state)

    state
  end

  # Stands in for registering again on `broker`, which ends in the producer monitoring it.
  defp registered(state, broker, opts \\ []) do
    state = %{state | broker_pid: broker, persisted_sequence_id: Keyword.get(opts, :persisted, -1)}

    {:noreply, state, {:continue, :start_batch_timer}} =
      ProducerState.written(Worker.handle_continue({:registered, Keyword.get(opts, :ready, true)}, state))

    state
  end

  defp receipt(state, sequence_id) do
    receipt = %Binary.CommandSendReceipt{sequence_id: sequence_id, message_id: message_id()}
    {:noreply, state} = Worker.handle_info({:send_receipt, receipt}, state)
    state
  end

  defp backdate({sequence_id, entry}), do: {sequence_id, %{entry | taken_at: entry.taken_at - 1_000}}

  defp assert_replied({_pid, ref}, reply), do: assert_received({^ref, ^reply})

  defp message_id, do: %Binary.MessageIdData{ledgerId: 7, entryId: 42, partition: -1}
end
