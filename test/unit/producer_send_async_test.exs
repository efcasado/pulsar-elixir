defmodule Pulsar.Producer.SendAsyncTest do
  @moduledoc false
  use ExUnit.Case, async: true

  import Pulsar.Test.Support.BrokerStub, only: [published: 0]

  alias Pulsar.Producer
  alias Pulsar.Producer.Worker
  alias Pulsar.Test.Support.BrokerStub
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
    def handle_cast({:send_message, payload, _opts, from}, :echo = state) do
      GenServer.reply(from, {:ok, payload})
      {:noreply, state}
    end

    def handle_cast({:send_message, _payload, _opts, _from}, :silent = state), do: {:noreply, state}

    def handle_cast({:send_message, payload, opts, from}, {:hold, owner} = state) do
      send(owner, {:held_send, from, payload, opts})
      {:noreply, state}
    end

    def handle_cast({:send_message, _payload, _opts, from}, {:answer, answer} = state) do
      GenServer.reply(from, answer)
      {:noreply, state}
    end

    def handle_cast({:send_message, _payload, opts, from}, {:opts, owner} = state) do
      send(owner, {:sent_opts, opts})
      GenServer.reply(from, :ok)
      {:noreply, state}
    end

    @impl true
    def handle_call({:publish_to_self, payload}, _from, state) do
      {:reply, Producer.send(self(), payload, timeout: 100), state}
    end
  end

  setup do
    broker = start_supervised!({BrokerStub, self()})

    %{state: ProducerState.new(broker)}
  end

  test "turns :deliver_after into a delivery time when it takes the send" do
    worker = start_supervised!({StubWorker, {:opts, self()}})
    before = System.system_time(:millisecond)

    assert :ok = Producer.send(worker, "later", deliver_after: 60_000)
    assert_receive {:sent_opts, opts}
    refute Keyword.has_key?(opts, :deliver_after)
    assert Keyword.fetch!(opts, :deliver_at_time) >= before + 60_000
    assert Keyword.fetch!(opts, :deliver_at_time) <= System.system_time(:millisecond) + 60_000
  end

  test "keeps a :deliver_at_time given alongside :deliver_after" do
    worker = start_supervised!({StubWorker, {:opts, self()}})

    assert :ok = Producer.send(worker, "later", deliver_at_time: 1_234, deliver_after: 60_000)
    assert_receive {:sent_opts, opts}
    assert Keyword.fetch!(opts, :deliver_at_time) == 1_234
  end

  test "applies :deliver_after when :deliver_at_time is given as nil" do
    worker = start_supervised!({StubWorker, {:opts, self()}})
    before = System.system_time(:millisecond)

    assert :ok = Producer.send(worker, "later", deliver_at_time: nil, deliver_after: 60_000)
    assert_receive {:sent_opts, opts}
    assert Keyword.fetch!(opts, :deliver_at_time) >= before + 60_000
  end

  test "refuses a :deliver_after that is not a number of milliseconds" do
    worker = start_supervised!({StubWorker, {:opts, self()}})

    assert_raise ArgumentError, ~r/:deliver_after must be an integer/, fn ->
      Producer.send(worker, "later", deliver_after: "5s")
    end

    refute_received {:sent_opts, _opts}
  end

  test "raises in the caller for a key or property that is not valid UTF-8" do
    worker = start_supervised!({StubWorker, {:opts, self()}})

    for {option, value} <- [
          partition_key: <<255>>,
          partition_key: String.duplicate("a", 20) <> <<255>>,
          properties: %{<<255>> => "value"},
          properties: %{"key" => <<255>>}
        ],
        send <- [&Producer.send_async/3, &Producer.send(&1, &2, [timeout: 1_000] ++ &3)] do
      assert_raise ArgumentError, ~r/:#{option} must be valid UTF-8/, fn ->
        send.(worker, "payload", [{option, value}])
      end
    end

    valid = [partition_key: "clé 🔑", properties: %{"größe" => "∞", atom: 1}]
    assert :ok = Producer.send(worker, "payload", valid)
    assert_received {:sent_opts, ^valid}
    refute_received {:sent_opts, _opts}
  end

  test "raises in the caller for a time that is out of range" do
    worker = start_supervised!({StubWorker, {:opts, self()}})

    for {option, value} <- [
          event_time: -1,
          event_time: 2 ** 64,
          event_time: ~U[1969-12-31 23:59:59Z],
          event_time: "2030",
          deliver_at_time: 2 ** 63
        ] do
      assert_raise ArgumentError, ~r/invalid :#{option}/, fn -> Producer.send(worker, "payload", [{option, value}]) end
    end

    refute_received {:sent_opts, _opts}
  end

  test "sends a DateTime as milliseconds" do
    worker = start_supervised!({StubWorker, {:opts, self()}})
    time = ~U[2030-01-01 00:00:00Z]

    assert :ok = Producer.send(worker, "payload", event_time: time, deliver_at_time: time)
    assert_receive {:sent_opts, opts}
    assert Enum.sort(opts) == [deliver_at_time: 1_893_456_000_000, event_time: 1_893_456_000_000]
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

      assert_receive {:held_send, from, "a", _opts}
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

  # `Topology.kind/1` reads anything that is not a supervisor as a worker, so a
  # stub answers `send/3` as a producer would.
  describe "send/3 over send_async/3" do
    test "answers with what the producer replied" do
      worker = start_supervised!({StubWorker, :echo})

      assert {:ok, "a"} = Producer.send(worker, "a")
    end

    test "gives up with a timeout of its own" do
      worker = start_supervised!({StubWorker, :silent})

      assert {:error, :timeout} = Producer.send(worker, "a", timeout: 20)
    end

    test "refuses to publish to the producer it is already running in" do
      worker = start_supervised!({StubWorker, :echo})

      assert {:error, :calling_self} = GenServer.call(worker, {:publish_to_self, "a"})
      assert Process.alive?(worker)
    end

    test "reports a producer that goes down" do
      worker = start_supervised!({StubWorker, :silent})
      task = Task.async(fn -> Producer.send(worker, "a") end)

      Process.sleep(20)
      GenServer.stop(worker, :shutdown)

      assert {:error, {:producer_died, :shutdown}} = Task.await(task)
    end
  end

  describe "send/3 with a finite timeout" do
    setup do
      %{worker: start_supervised!({StubWorker, {:hold, self()}})}
    end

    test "asks again until the worker takes the send", %{worker: worker} do
      task = Task.async(fn -> Producer.send(worker, "a", timeout: 5_000) end)

      # The wait must not grow, or it would outlast a worker that becomes ready late in the timeout.
      for _attempt <- 1..10 do
        assert_receive {:held_send, from, "a", _opts}, 500
        GenServer.reply(from, {:error, :not_ready})
      end

      assert_receive {:held_send, from, "a", _opts}, 500
      GenServer.reply(from, {:ok, :message_id})

      assert Task.await(task) == {:ok, :message_id}
      refute_received {:held_send, _from, _payload, _opts}
    end

    test "counts :deliver_after from the call", %{worker: worker} do
      earliest = System.system_time(:millisecond) + 60_000
      task = Task.async(fn -> Producer.send(worker, "a", timeout: 5_000, deliver_after: 60_000) end)

      assert_receive {:held_send, from, "a", first}
      assert Keyword.fetch!(first, :deliver_at_time) >= earliest
      GenServer.reply(from, {:error, :not_ready})

      assert_receive {:held_send, from, "a", second}, 500
      assert Keyword.fetch!(second, :deliver_at_time) == Keyword.fetch!(first, :deliver_at_time)
      GenServer.reply(from, {:ok, :message_id})
      assert Task.await(task) == {:ok, :message_id}
    end

    test "answers :timeout when no worker takes the send in time" do
      worker = start_supervised!({StubWorker, {:answer, {:error, :not_ready}}}, id: :refusing)

      assert Producer.send(worker, "a", timeout: 50) == {:error, :timeout}
    end

    test "does not send again what a worker has taken", %{worker: worker} do
      assert Producer.send(worker, "a", timeout: 20) == {:error, :timeout}
      assert_receive {:held_send, _from, "a", _opts}
      refute_received {:held_send, _from, _payload, _opts}
    end

    test "reports a worker that goes down with the send", %{worker: worker} do
      task = Task.async(fn -> Producer.send(worker, "a", timeout: 5_000) end)
      assert_receive {:held_send, _from, "a", _opts}
      GenServer.stop(worker, :shutdown)

      assert Task.await(task) == {:error, {:producer_died, :shutdown}}
    end

    test "answers any other refusal at once", %{worker: worker} do
      task = Task.async(fn -> Producer.send(worker, "a", timeout: 5_000) end)
      assert_receive {:held_send, from, "a", _opts}
      GenServer.reply(from, {:error, :producer_queue_full})

      assert Task.await(task) == {:error, :producer_queue_full}
    end
  end

  test "makes one attempt without a finite timeout" do
    worker = start_supervised!({StubWorker, {:answer, {:error, :not_ready}}})

    assert Producer.send(worker, "a") == {:error, :not_ready}
    assert Producer.send(worker, "a", timeout: :infinity) == {:error, :not_ready}
  end

  test "hands the send over with a timeout of 0" do
    worker = start_supervised!({StubWorker, {:hold, self()}})

    assert Producer.send(worker, "a", timeout: 0) == {:error, :timeout}
    assert_receive {:held_send, _from, "a", _opts}
  end

  ## Helpers

  defp send_async_to(worker, payload) do
    ref = Process.monitor(worker, alias: :demonitor)
    GenServer.cast(worker, {:send_message, payload, [], {ref, ref}})

    ref
  end

  defp cast(state, payload) do
    {_ref, result} = cast_with_ref(state, payload)

    result
  end

  defp cast_with_ref(state, payload) do
    ref = make_ref()

    {ref, ProducerState.written(Worker.handle_cast({:send_message, payload, [], {self(), ref}}, state))}
  end
end
