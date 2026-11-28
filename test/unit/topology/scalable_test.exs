defmodule Pulsar.Topology.ScalableTest do
  use ExUnit.Case, async: true

  import ExUnit.CaptureLog

  alias Pulsar.Protocol.Binary.Pulsar.Proto
  alias Pulsar.Topology
  alias Pulsar.Topology.Controller
  alias Pulsar.Topology.Root

  @topic "topic://public/default/orders"
  @name "orders-billing"

  defmodule OptsWorker do
    @moduledoc false
    use Agent

    def start_link(opts), do: Agent.start_link(fn -> opts end)
  end

  # Stands in for the broker connection a session lives on: the controller monitors it, and
  # closing a session casts to it.
  defp fake_broker do
    start_supervised!(Supervisor.child_spec({Task, fn -> Process.sleep(:infinity) end}, id: make_ref()))
  end

  # Reports each watch to the test, which then plays the broker's part.
  defp watcher(test, answers) do
    {:ok, agent} = Agent.start_link(fn -> answers end)

    fn topic, controller, opts ->
      answer = Agent.get_and_update(agent, fn [answer | rest] -> {answer, if(rest == [], do: [answer], else: rest)} end)
      send(test, {:watched, topic, controller, opts, answer})
      answer
    end
  end

  defp start_scalable(answers, opts \\ [], controller_opts \\ []) do
    topology_opts =
      Keyword.merge([topic: @topic, name: @name, client: :test, partition_discovery_interval_ms: false], opts)

    controller_opts = Keyword.put(controller_opts, :watcher, watcher(self(), answers))

    root =
      start_supervised!(%{
        id: {:root, System.unique_integer([:positive])},
        start: {Root, :start_link, [OptsWorker, [], :consumers, topology_opts, controller_opts]},
        type: :supervisor
      })

    {root, controller(root)}
  end

  defp controller(root) do
    [pid] = for {{Controller, _kind, _topic, _scheme}, pid, _type, _modules} <- Supervisor.which_children(root), do: pid
    pid
  end

  defp segment(id, first, last, state \\ :ACTIVE, created_at \\ 1_000) do
    %Proto.SegmentInfoProto{segment_id: id, hash_start: first, hash_end: last, state: state, created_at_ms: created_at}
  end

  defp update(session_id, epoch, segments) do
    %Proto.CommandScalableTopicUpdate{
      session_id: session_id,
      dag: %Proto.ScalableTopicDAG{epoch: epoch, segments: segments},
      resolved_topic_name: @topic
    }
  end

  defp push(controller, broker, update) do
    send(controller, {:scalable_topic_update, broker, update})
    # A call is handled after every message sent before it, so the update has been applied.
    :sys.get_state(controller)
  end

  defp segment_opts(root) do
    for {id, worker} <- Topology.partitions(root), is_pid(worker), into: %{}, do: {id, Agent.get(worker, & &1)}
  end

  test "consumes every segment of the layout, each on the topic backing it" do
    broker = fake_broker()
    {root, controller} = start_scalable([{:ok, broker, 1}])
    assert_receive {:watched, @topic, ^controller, opts, _answer}
    assert Keyword.fetch!(opts, :create_if_missing)

    assert {:error, :timeout} = Topology.await_ready(root, 50)

    push(controller, broker, update(1, 0, [segment(0, 0x0000, 0x7FFF), segment(1, 0x8000, 0xFFFF)]))

    assert :ok = Topology.await_ready(root, 1_000)
    assert GenServer.call(controller, :status) == {:ready, {:scalable, 0}}

    assert %{0 => first, 1 => second} = segment_opts(root)
    assert Keyword.fetch!(first, :topic) == "segment://public/default/orders/0000-7fff-0"
    assert Keyword.fetch!(second, :topic) == "segment://public/default/orders/8000-ffff-1"

    for {id, opts} <- [{0, first}, {1, second}] do
      assert Keyword.fetch!(opts, :base_topic) == @topic
      assert Keyword.fetch!(opts, :segment) == id
      assert Keyword.fetch!(opts, :partition) == nil
      assert Keyword.fetch!(opts, :name) == "#{@name}-segment-#{id}-1"
      refute Keyword.fetch!(opts, :force_create_topic)
    end
  end

  test "keeps a sealed segment and its workers when a split adds its children" do
    broker = fake_broker()
    {root, controller} = start_scalable([{:ok, broker, 1}])
    push(controller, broker, update(1, 0, [segment(0, 0x0000, 0xFFFF)]))
    [{0, sealed_worker}] = Topology.partitions(root)

    split = [segment(0, 0x0000, 0xFFFF, :SEALED), segment(1, 0x0000, 0x7FFF), segment(2, 0x8000, 0xFFFF)]
    push(controller, broker, update(1, 1, split))

    assert root |> Topology.partitions() |> Enum.map(&elem(&1, 0)) |> Enum.sort() == [0, 1, 2]
    assert {0, ^sealed_worker} = List.keyfind(Topology.partitions(root), 0, 0)
    assert GenServer.call(controller, :status) == {:ready, {:scalable, 1}}
  end

  test "stops consuming a segment once it leaves the layout" do
    broker = fake_broker()
    {root, controller} = start_scalable([{:ok, broker, 1}])
    split = [segment(0, 0x0000, 0xFFFF, :SEALED), segment(1, 0x0000, 0x7FFF), segment(2, 0x8000, 0xFFFF)]
    push(controller, broker, update(1, 1, split))

    push(controller, broker, update(1, 2, [segment(1, 0x0000, 0x7FFF), segment(2, 0x8000, 0xFFFF)]))

    assert root |> Topology.partitions() |> Enum.map(&elem(&1, 0)) |> Enum.sort() == [1, 2]
    refute Enum.any?(Supervisor.which_children(root), &match?({{:segment, 0, _topic}, _pid, _type, _modules}, &1))
  end

  test "changes nothing for a layout the broker repeats" do
    broker = fake_broker()
    {root, controller} = start_scalable([{:ok, broker, 1}])
    split = [segment(0, 0x0000, 0xFFFF, :SEALED), segment(1, 0x0000, 0x7FFF), segment(2, 0x8000, 0xFFFF)]
    push(controller, broker, update(1, 1, split))
    workers = Topology.partitions(root)

    push(controller, broker, update(1, 1, split))

    assert Topology.partitions(root) == workers
    assert GenServer.call(controller, :status) == {:ready, {:scalable, 1}}
  end

  test "opens a new session when its connection is lost, and keeps consuming meanwhile" do
    old_broker = fake_broker()
    new_broker = fake_broker()
    {root, controller} = start_scalable([{:ok, old_broker, 1}, {:ok, new_broker, 2}])
    push(controller, old_broker, update(1, 0, [segment(0, 0x0000, 0xFFFF)]))
    workers = Topology.workers(root)

    capture_log(fn ->
      send(controller, {:scalable_topic_session_lost, old_broker, 1})
      assert_receive {:watched, @topic, ^controller, _opts, {:ok, ^new_broker, 2}}, 1_000
    end)

    assert Topology.workers(root) == workers
    assert GenServer.call(controller, :status) == {:ready, {:scalable, 0}}

    # The old session's updates no longer count; the new one's do.
    push(controller, old_broker, update(1, 5, [segment(9, 0x0000, 0xFFFF)]))
    assert root |> Topology.partitions() |> Enum.map(&elem(&1, 0)) == [0]

    push(controller, new_broker, update(2, 1, [segment(0, 0x0000, 0xFFFF, :SEALED), segment(1, 0x0000, 0xFFFF)]))
    assert root |> Topology.partitions() |> Enum.map(&elem(&1, 0)) |> Enum.sort() == [0, 1]
  end

  test "opens a new session when the broker it was on goes down" do
    old_broker = fake_broker()
    {_root, controller} = start_scalable([{:ok, old_broker, 1}, {:ok, fake_broker(), 2}])
    assert_receive {:watched, _topic, ^controller, _opts, {:ok, ^old_broker, 1}}

    capture_log(fn ->
      Process.exit(old_broker, :kill)
      assert_receive {:watched, _topic, ^controller, _opts, {:ok, _new_broker, 2}}, 1_000
    end)
  end

  test "retries a lookup the broker cannot serve yet" do
    broker = fake_broker()
    {root, controller} = start_scalable([{:ok, broker, 1}, {:ok, broker, 2}])

    capture_log(fn ->
      refused = %Proto.CommandScalableTopicUpdate{session_id: 1, error: :ServiceNotReady, message: "not yet"}
      send(controller, {:scalable_topic_update, broker, refused})
      assert_receive {:watched, _topic, ^controller, _opts, {:ok, ^broker, 2}}, 1_000
    end)

    push(controller, broker, update(2, 0, [segment(0, 0x0000, 0xFFFF)]))
    assert :ok = Topology.await_ready(root, 1_000)
  end

  test "retries a watch that cannot reach a broker" do
    broker = fake_broker()

    capture_log(fn ->
      {_root, controller} = start_scalable([{:error, :no_broker_available}, {:ok, broker, 1}])
      assert_receive {:watched, _topic, ^controller, _opts, {:error, :no_broker_available}}
      assert_receive {:watched, _topic, ^controller, _opts, {:ok, ^broker, 1}}, 1_000
    end)
  end

  test "stops when the broker refuses the topic for good" do
    broker = fake_broker()
    opts = [topic: @topic, name: @name, client: :test, partition_discovery_interval_ms: false]
    opts = Keyword.put(opts, :force_create_topic, false)
    config = %{worker: OptsWorker, kind: :consumers, opts: opts}

    {:ok, controller} = GenServer.start(Controller, {self(), config, [watcher: watcher(self(), [{:ok, broker, 1}])]})
    assert_receive {:watched, _topic, ^controller, watch_opts, _answer}
    refute Keyword.fetch!(watch_opts, :create_if_missing)

    ref = Process.monitor(controller)
    refused = %Proto.CommandScalableTopicUpdate{session_id: 1, error: :TopicNotFound, message: "not found"}

    capture_log(fn ->
      send(controller, {:scalable_topic_update, broker, refused})
      assert_receive {:DOWN, ^ref, :process, ^controller, {:scalable_topic_lookup_failed, {:TopicNotFound, "not found"}}}
    end)
  end

  test "stops on a layout it cannot read" do
    broker = fake_broker()
    opts = [topic: @topic, name: @name, client: :test, partition_discovery_interval_ms: false]
    config = %{worker: OptsWorker, kind: :consumers, opts: opts}

    {:ok, controller} = GenServer.start(Controller, {self(), config, [watcher: watcher(self(), [{:ok, broker, 1}])]})
    assert_receive {:watched, _topic, ^controller, _opts, _answer}
    ref = Process.monitor(controller)

    capture_log(fn ->
      send(controller, {:scalable_topic_update, broker, update(1, 0, [%Proto.SegmentInfoProto{segment_id: 0}])})
      assert_receive {:DOWN, ^ref, :process, ^controller, :malformed_scalable_topic_update}
    end)
  end

  test "gives up on a session that never sends a layout" do
    broker = fake_broker()

    capture_log(fn ->
      {_root, controller} = start_scalable([{:ok, broker, 1}, {:ok, broker, 2}], [], layout_timeout: 50)
      assert_receive {:watched, _topic, ^controller, _opts, {:ok, ^broker, 1}}
      assert_receive {:watched, _topic, ^controller, _opts, {:ok, ^broker, 2}}, 1_000
    end)
  end

  test "keeps a session that has sent a layout when its timeout arrives anyway" do
    broker = fake_broker()
    {_root, controller} = start_scalable([{:ok, broker, 1}, {:ok, broker, 2}])
    push(controller, broker, update(1, 0, [segment(0, 0x0000, 0xFFFF)]))

    send(controller, {:layout_timeout, 1})

    assert %{session: %{id: 1}} = :sys.get_state(controller)
    refute_received {:watched, _topic, ^controller, _opts, {:ok, ^broker, 2}}
  end

  test "consumes a segment in a state it does not know, and keeps one that moves into such a state" do
    broker = fake_broker()
    {root, controller} = start_scalable([{:ok, broker, 1}])
    push(controller, broker, update(1, 0, [segment(0, 0x0000, 0x7FFF), segment(1, 0x8000, 0xFFFF, 7)]))
    workers = Topology.partitions(root)
    assert workers |> Enum.map(&elem(&1, 0)) |> Enum.sort() == [0, 1]

    push(controller, broker, update(1, 1, [segment(0, 0x0000, 0x7FFF, 7), segment(1, 0x8000, 0xFFFF, 7)]))

    assert Topology.partitions(root) == workers
  end

  test "applies a lower epoch from a new session, as for a topic created again" do
    old_broker = fake_broker()
    new_broker = fake_broker()
    {root, controller} = start_scalable([{:ok, old_broker, 1}, {:ok, new_broker, 2}])
    split = [segment(0, 0x0000, 0xFFFF, :SEALED), segment(1, 0x0000, 0x7FFF), segment(2, 0x8000, 0xFFFF)]
    push(controller, old_broker, update(1, 3, split))

    capture_log(fn ->
      send(controller, {:scalable_topic_session_lost, old_broker, 1})
      assert_receive {:watched, _topic, ^controller, _opts, {:ok, ^new_broker, 2}}, 1_000
    end)

    push(controller, new_broker, update(2, 0, [segment(0, 0x0000, 0xFFFF)]))
    assert root |> Topology.partitions() |> Enum.map(&elem(&1, 0)) == [0]
    assert GenServer.call(controller, :status) == {:ready, {:scalable, 0}}
  end

  test "a restarted controller takes over the segments that are still running" do
    broker = fake_broker()
    {root, controller} = start_scalable([{:ok, broker, 1}])
    assert_receive {:watched, _topic, ^controller, _opts, _answer}
    split = [segment(0, 0x0000, 0xFFFF, :SEALED), segment(1, 0x0000, 0x7FFF), segment(2, 0x8000, 0xFFFF)]
    push(controller, broker, update(1, 1, split))
    workers = Map.new(Topology.partitions(root))

    capture_log(fn ->
      Process.exit(controller, :kill)
      assert_receive {:watched, _topic, restarted, _opts, _answer}, 1_000
      refute restarted == controller

      push(restarted, broker, update(1, 2, [segment(1, 0x0000, 0x7FFF), segment(2, 0x8000, 0xFFFF)]))
    end)

    assert Map.new(Topology.partitions(root)) == Map.take(workers, [1, 2])
  end

  test "starts a segment created after startup at the configured position" do
    broker = fake_broker()
    {root, controller} = start_scalable([{:ok, broker, 1}], initial_position: :latest, start_timestamp: 1_000)
    push(controller, broker, update(1, 0, [segment(0, 0x0000, 0xFFFF)]))
    split = [segment(0, 0x0000, 0xFFFF, :SEALED), segment(1, 0x0000, 0x7FFF), segment(2, 0x8000, 0xFFFF)]
    push(controller, broker, update(1, 1, split))

    opts = segment_opts(root)
    assert Keyword.fetch!(opts[0], :initial_position) == :latest
    assert Keyword.fetch!(opts[0], :start_timestamp) == 1_000

    for id <- [1, 2] do
      assert Keyword.fetch!(opts[id], :initial_position) == :latest
      assert Keyword.fetch!(opts[id], :start_timestamp) == 1_000
    end
  end

  test "replaces a segment whose id comes back as another segment, as when the topic is created again" do
    old_broker = fake_broker()
    new_broker = fake_broker()
    {root, controller} = start_scalable([{:ok, old_broker, 1}, {:ok, new_broker, 2}])
    push(controller, old_broker, update(1, 0, [segment(0, 0x0000, 0xFFFF, :ACTIVE, 1_000)]))
    [{0, old_worker}] = Topology.partitions(root)

    capture_log(fn ->
      send(controller, {:scalable_topic_session_lost, old_broker, 1})
      assert_receive {:watched, _topic, ^controller, _opts, {:ok, ^new_broker, 2}}, 1_000
    end)

    # The same id and hash range, so the same segment topic, but created anew.
    push(controller, new_broker, update(2, 0, [segment(0, 0x0000, 0xFFFF, :ACTIVE, 2_000)]))

    assert [{0, new_worker}] = Topology.partitions(root)
    refute new_worker == old_worker
    refute Process.alive?(old_worker)
  end
end
