defmodule Pulsar.Producer.SendAsyncTest do
  @moduledoc false
  use ExUnit.Case, async: true

  import Pulsar.Test.Support.BrokerStub, only: [published: 0]

  alias Pulsar.Producer
  alias Pulsar.Producer.Message
  alias Pulsar.Producer.Worker
  alias Pulsar.Test.Support.BrokerStub
  alias Pulsar.Test.Support.ProducerRoot
  alias Pulsar.Test.Support.ProducerState

  # Stands in for a producer worker: it answers the cast, or sits on it, so `await/2` can be
  # driven without a broker behind it.
  defmodule StubWorker do
    @moduledoc false
    use GenServer

    def start_link(answer), do: GenServer.start_link(__MODULE__, answer)

    @impl true
    def init(answer), do: {:ok, answer}

    @impl true
    def handle_cast({:send_message, payload, _metadata, from}, :echo = state) do
      GenServer.reply(from, {:ok, payload})
      {:noreply, state}
    end

    def handle_cast({:send_message, _payload, _metadata, _from}, :silent = state), do: {:noreply, state}

    def handle_cast({:send_message, payload, metadata, from}, {:hold, owner} = state) do
      send(owner, {:held_send, from, payload, metadata})
      {:noreply, state}
    end

    def handle_cast({:send_message, _payload, _metadata, from}, {:answer, answer} = state) do
      GenServer.reply(from, answer)
      {:noreply, state}
    end

    @impl true
    def handle_call({:publish_to, producer, payload}, _from, state) do
      {:reply, Producer.send(producer, payload, timeout: 100), state}
    end
  end

  setup do
    broker = start_supervised!({BrokerStub, self()})

    %{state: ProducerState.new(broker)}
  end

  test "raises in the caller for an option that cannot be encoded" do
    producer = start_producer({:hold, self()})

    for opts <- [[partition_key: <<255>>], [event_time: -1], [deliver_after: "5s"]],
        send <- [&Producer.send_async/3, &Producer.send(&1, &2, [timeout: 1_000] ++ &3)] do
      assert_raise ArgumentError, fn -> send.(producer, "payload", opts) end
    end

    refute_received {:held_send, _from, _payload, _metadata}
  end

  test "preserves linked exit semantics", ctx do
    assert {:noreply, state} = Worker.handle_info({:EXIT, self(), :normal}, ctx.state)
    assert state == ctx.state

    assert {:stop, :shutdown, state} = Worker.handle_info({:EXIT, self(), :shutdown}, ctx.state)
    assert state == ctx.state

    assert {:stop, {:shutdown, :finished}, state} =
             Worker.handle_info({:EXIT, self(), {:shutdown, :finished}}, ctx.state)

    assert state == ctx.state

    assert {:stop, :boom, state} = Worker.handle_info({:EXIT, self(), :boom}, ctx.state)
    assert state == ctx.state
  end

  describe "taking a send by cast" do
    test "publishes it and parks its caller", ctx do
      {:noreply, state} = cast(ctx.state, "a")

      assert [_sent] = published()
      assert map_size(state.pending_frames) == 1
      assert state.pending_messages == 1
    end

    test "delivers a refusal to its caller rather than returning it", ctx do
      state = %{ctx.state | max_pending_messages: 1}
      {:noreply, state} = cast(state, "a")

      {ref, {:noreply, state}} = cast_with_ref(state, "b")

      assert_received {^ref, {:error, :producer_queue_full}}
      assert map_size(state.pending_frames) == 1
    end

    test "refuses while the producer is still registering", ctx do
      {ref, {:noreply, state}} = cast_with_ref(%{ctx.state | phase: :starting}, "a")

      assert_received {^ref, {:error, :not_ready}}
      assert [] == published()
      assert state.pending_messages == 0
    end

    test "publishes in the order it was handed the messages", ctx do
      state =
        Enum.reduce(["a", "b", "c"], ctx.state, fn payload, acc ->
          {:noreply, next} = cast(acc, payload)
          next
        end)

      assert map_size(state.pending_frames) == 3
      assert ["a", "b", "c"] == Enum.map(published(), & &1.payload)
    end
  end

  describe "await/2" do
    test "answers with what the producer replied" do
      worker = start_supervised!({StubWorker, :echo})

      ref = send_async_to(worker, "a")

      assert {:ok, "a"} = Producer.await(ref)
    end

    test "reports a producer that goes down before answering" do
      worker = start_supervised!({StubWorker, :silent})

      ref = send_async_to(worker, "a")
      GenServer.stop(worker, :shutdown)

      assert {:error, {:producer_died, :shutdown}} = Producer.await(ref)
    end

    test "gives up on its own without cancelling the send" do
      worker = start_supervised!({StubWorker, :silent})

      ref = send_async_to(worker, "a")

      assert {:error, :timeout} = Producer.await(ref, 20)
      assert Process.alive?(worker), "the send is still the producer's to answer"
    end

    test "cannot recover an answer after timing out" do
      worker = start_supervised!({StubWorker, {:hold, self()}})
      ref = send_async_to(worker, "a")

      assert_receive {:held_send, from, "a", _metadata}
      assert {:error, :timeout} = Producer.await(ref, 0)

      GenServer.reply(from, {:ok, "a"})

      refute_receive {^ref, _reply}
      assert {:error, :timeout} = Producer.await(ref, 0)
    end

    test "belongs to the process that started the send" do
      worker = start_supervised!({StubWorker, :echo})
      ref = send_async_to(worker, "a")

      elsewhere = Task.async(fn -> Producer.await(ref, 20) end)

      assert {:error, :timeout} = Task.await(elsewhere)
      assert {:ok, "a"} = Producer.await(ref), "the answer was here all along"
    end

    test "leaves nothing behind for a send it already answered" do
      worker = start_supervised!({StubWorker, :echo})

      ref = send_async_to(worker, "a")
      assert {:ok, "a"} = Producer.await(ref)

      GenServer.stop(worker, :shutdown)

      refute_receive {:DOWN, ^ref, :process, _pid, _reason}, 50
    end
  end

  describe "send/3 over send_async/3" do
    test "answers with what the producer replied" do
      assert {:ok, "a"} = Producer.send(start_producer(:echo), "a")
    end

    test "gives up with a timeout of its own" do
      assert {:error, :timeout} = Producer.send(start_producer(:silent), "a", timeout: 20)
    end

    test "refuses to publish to the producer it is already running in" do
      worker = start_supervised!({StubWorker, :echo})
      producer = start_supervised!({ProducerRoot, worker})

      assert {:error, :calling_self} = GenServer.call(worker, {:publish_to, producer, "a"})
      assert Process.alive?(worker)
    end

    test "reports a producer that goes down" do
      worker = start_supervised!({StubWorker, :silent})
      producer = start_supervised!({ProducerRoot, worker})
      task = Task.async(fn -> Producer.send(producer, "a") end)

      Process.sleep(20)
      GenServer.stop(worker, :shutdown)

      assert {:error, {:producer_died, :shutdown}} = Task.await(task)
    end
  end

  describe "send/3 with a finite timeout" do
    setup do
      worker = start_supervised!({StubWorker, {:hold, self()}})
      %{worker: worker, producer: start_supervised!({ProducerRoot, worker})}
    end

    test "asks again until the worker takes the send", %{producer: producer} do
      task = Task.async(fn -> Producer.send(producer, "a", timeout: 5_000) end)

      # The wait must not grow, or it would outlast a worker that becomes ready late in the timeout.
      for _attempt <- 1..10 do
        assert_receive {:held_send, from, "a", _metadata}, 500
        GenServer.reply(from, {:error, :not_ready})
      end

      assert_receive {:held_send, from, "a", _metadata}, 500
      GenServer.reply(from, {:ok, :message_id})

      assert Task.await(task) == {:ok, :message_id}
      refute_received {:held_send, _from, _payload, _metadata}
    end

    test "counts :deliver_after from the call", %{producer: producer} do
      task = Task.async(fn -> Producer.send(producer, "a", timeout: 5_000, deliver_after: 60_000) end)

      assert_receive {:held_send, from, "a", first}
      GenServer.reply(from, {:error, :not_ready})

      assert_receive {:held_send, from, "a", ^first}, 500
      GenServer.reply(from, {:ok, :message_id})
      assert Task.await(task) == {:ok, :message_id}
    end

    test "answers :timeout when no worker takes the send in time" do
      worker = start_supervised!({StubWorker, {:answer, {:error, :not_ready}}}, id: :refusing)
      producer = start_supervised!({ProducerRoot, worker}, id: :refusing_producer)

      assert Producer.send(producer, "a", timeout: 50) == {:error, :timeout}
    end

    test "does not send again what a worker has taken", %{producer: producer} do
      assert Producer.send(producer, "a", timeout: 20) == {:error, :timeout}
      assert_receive {:held_send, _from, "a", _metadata}
      refute_received {:held_send, _from, _payload, _metadata}
    end

    test "reports a worker that goes down with the send", %{worker: worker, producer: producer} do
      task = Task.async(fn -> Producer.send(producer, "a", timeout: 5_000) end)
      assert_receive {:held_send, _from, "a", _metadata}
      GenServer.stop(worker, :shutdown)

      assert Task.await(task) == {:error, {:producer_died, :shutdown}}
    end

    test "answers any other refusal at once", %{producer: producer} do
      task = Task.async(fn -> Producer.send(producer, "a", timeout: 5_000) end)
      assert_receive {:held_send, from, "a", _metadata}
      GenServer.reply(from, {:error, :producer_queue_full})

      assert Task.await(task) == {:error, :producer_queue_full}
    end
  end

  test "makes one attempt without a finite timeout" do
    producer = start_producer({:answer, {:error, :not_ready}})

    assert Producer.send(producer, "a") == {:error, :not_ready}
    assert Producer.send(producer, "a", timeout: :infinity) == {:error, :not_ready}
  end

  test "hands the send over with a timeout of 0" do
    producer = start_producer({:hold, self()})

    assert Producer.send(producer, "a", timeout: 0) == {:error, :timeout}
    assert_receive {:held_send, _from, "a", _metadata}
  end

  ## Helpers

  defp start_producer(answer), do: start_supervised!({ProducerRoot, start_supervised!({StubWorker, answer})})

  defp send_async_to(worker, payload) do
    ref = Process.monitor(worker, alias: :demonitor)
    GenServer.cast(worker, {:send_message, payload, Message.encode(payload, [], false), {ref, ref}})

    ref
  end

  defp cast(state, payload) do
    {_ref, result} = cast_with_ref(state, payload)

    result
  end

  defp cast_with_ref(state, payload) do
    ref = make_ref()

    {ref,
     ProducerState.written(
       Worker.handle_cast({:send_message, payload, ProducerState.metadata(state, payload), {self(), ref}}, state)
     )}
  end
end
