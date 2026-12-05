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
    use GenServer, restart: :transient

    def start_link(opts), do: GenServer.start_link(__MODULE__, opts)
    def init(opts), do: {:ok, %{opts: opts, controller: nil, released?: false}}
    def handle_call(:opts, _from, state), do: {:reply, state.opts, state}

    # Plays a stream worker's part: it reports each status it is told, the test decides when
    # it has drained, and once released it says so to whichever controller asks.
    def handle_info({:segment_assignment, status, controller}, state) do
      send(state.opts[:init_args], {:assignment, self(), status})
      if state.released?, do: send(controller, {:segment_released, self()})
      {:noreply, %{state | controller: controller}}
    end

    def handle_info(:release, state) do
      send(state.controller, {:segment_released, self()})
      {:noreply, %{state | released?: true}}
    end
  end

  # Plays a scalable producer's segment worker: told its segment was sealed, it hands back to the
  # router at once, then tells the test.
  defmodule SegmentWorker do
    @moduledoc false
    use GenServer

    def start_link(opts), do: GenServer.start_link(__MODULE__, opts)
    def init(opts), do: {:ok, opts}
    def handle_call(:ready?, _from, opts), do: {:reply, true, opts}

    def handle_info({:segment_sealed, router}, opts) do
      send(router, {:handed_back, self()})
      send(opts[:init_args], {:sealed, Keyword.fetch!(opts, :segment), self()})
      {:noreply, opts}
    end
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
    start_root(OptsWorker, :consumers, answers, opts, controller_opts)
  end

  defp start_producer(answers) do
    start_root(
      SegmentWorker,
      :producers,
      answers,
      [producer_type: :scalable, send_timeout: 30_000, max_pending_messages: 10],
      []
    )
  end

  defp start_root(worker, kind, answers, opts, controller_opts) do
    topology_opts =
      Keyword.merge(
        [topic: @topic, name: @name, client: :test, partition_discovery_interval_ms: false, init_args: self()],
        opts
      )

    controller_opts = Keyword.put(controller_opts, :watcher, watcher(self(), answers))

    root =
      start_supervised!(%{
        id: {:root, System.unique_integer([:positive])},
        start: {Root, :start_link, [worker, [], kind, topology_opts, controller_opts]},
        type: :supervisor
      })

    {root, controller(root)}
  end

  defp router(root), do: Topology.router(root)

  defp routed(root), do: root |> router() |> :sys.get_state() |> Map.fetch!(:segments) |> Map.keys() |> Enum.sort()

  defp ranges(root),
    do: root |> router() |> :sys.get_state() |> Map.fetch!(:segments) |> Enum.map(&elem(&1, 1).range) |> Enum.sort()

  defp controller(root) do
    [pid] = for {{Controller, _kind, _topic, _scheme}, pid, _type, _modules} <- Supervisor.which_children(root), do: pid
    pid
  end

  defp segment(id, first, last, state \\ :ACTIVE, created_at \\ 1_000) do
    %Proto.SegmentInfoProto{segment_id: id, hash_start: first, hash_end: last, state: state, created_at_ms: created_at}
  end

  defp opts_of(opts, id), do: opts |> Map.fetch!(id) |> Map.new()

  defp legacy(id, topic, state, created_at) do
    %{segment(id, 0x0000, 0xFFFF, state, created_at) | legacy_topic_name: topic}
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

  # Reports the reconciliations of every controller, which each test tells apart by pid.
  defp listen_reconciliation do
    id = make_ref()
    :telemetry.attach(id, [:pulsar, :topology, :reconciliation, :stop], &__MODULE__.reconciled/4, self())
    on_exit(fn -> :telemetry.detach(id) end)
  end

  def reconciled(_event, _measurements, metadata, test), do: send(test, {:reconciled, self(), metadata})

  defp segment_opts(root) do
    for {id, worker} <- Topology.partitions(root), is_pid(worker), into: %{}, do: {id, GenServer.call(worker, :opts)}
  end

  test "stream consumers use controller assignments, allowing an idle consumer and rejecting stale updates" do
    broker = fake_broker()
    leader = fake_broker()
    test_pid = self()

    subscriber = fn url, ^broker, command, :test ->
      send(test_pid, {:subscribed, url, command})
      {:ok, leader, 2}
    end

    {root, controller} =
      start_scalable(
        [{:ok, broker, 1}],
        [consumer_type: :stream, subscription_name: "orders"],
        subscriber: subscriber
      )

    dag = %{update(1, 0, [segment(0, 0, 0xFFFF)]).dag | controller_broker_url: "pulsar://leader:6650"}
    push(controller, broker, %Proto.CommandScalableTopicUpdate{session_id: 1, dag: dag})

    assert_receive {:subscribed, "pulsar://leader:6650",
                    %Proto.CommandScalableTopicSubscribe{topic: @topic, subscription: "orders", consumer_type: :STREAM}}

    push_assignment(controller, leader, 2, 3, [])
    assert :ok = Topology.await_ready(root, 1_000)
    assert Topology.workers(root) == []

    assigned = %Proto.ScalableAssignedSegment{
      segment_id: 9,
      segment_topic: "segment://public/default/orders/0000-ffff-9",
      bucket_ranges: [%Proto.IntRange{start: 0, end: 0xFFFF}]
    }

    push_assignment(controller, leader, 2, 2, [assigned])
    assert Topology.workers(root) == []

    push_assignment(controller, leader, 2, 3, [assigned])
    assert %{9 => worker_opts} = segment_opts(root)
    assert worker_opts[:subscription_type] == :key_shared
    assert worker_opts[:ack_type] == :individual
    assert worker_opts[:bucket_ranges] == assigned.bucket_ranges
    [worker] = Topology.workers(root)
    assert_receive {:assignment, ^worker, :assigned}

    # An unchanged assignment is not sent again.
    push_assignment(controller, leader, 2, 4, [assigned])
    assert Topology.workers(root) == [worker]
    refute_received {:assignment, ^worker, _status}

    push_assignment(controller, leader, 2, 5, [])
    assert_receive {:assignment, ^worker, :revoked}
    assert GenServer.call(controller, :status) == :initializing

    release(controller, worker)
    assert :ok = Topology.await_ready(root, 1_000)
    assert Topology.workers(root) == []
  end

  test "registers again under the same identity when the first assignment never comes" do
    broker = fake_broker()
    leader = fake_broker()
    test_pid = self()

    subscriber = fn _url, ^broker, command, :test ->
      send(test_pid, {:subscribed, command.consumer_name})
      {:ok, leader, System.unique_integer([:positive])}
    end

    {_root, controller} =
      start_scalable(
        [{:ok, broker, 1}, {:ok, broker, 2}],
        [consumer_type: :stream, subscription_name: "orders"],
        subscriber: subscriber,
        layout_timeout: 50
      )

    push(controller, broker, update(1, 0, [segment(0, 0, 0xFFFF)]))
    assert_receive {:subscribed, name}

    # The registration's session sends nothing, so it is given up on and the topic watched again.
    capture_log(fn -> assert_receive {:watched, @topic, ^controller, _opts, {:ok, ^broker, 2}}, 5_000 end)
    push(controller, broker, update(2, 0, [segment(0, 0, 0xFFFF)]))
    assert_receive {:subscribed, ^name}
  end

  test "reopens the controller session with the same identity and preserves its live worker" do
    old_broker = fake_broker()
    new_broker = fake_broker()
    test_pid = self()

    subscriber = fn _url, broker, command, :test ->
      id = if broker == old_broker, do: 11, else: 12
      send(test_pid, {:subscribed, broker, command.consumer_name})
      {:ok, broker, id}
    end

    {root, controller} =
      start_scalable(
        [{:ok, old_broker, 1}, {:ok, new_broker, 2}],
        [consumer_type: :stream, subscription_name: "orders"],
        subscriber: subscriber
      )

    push(controller, old_broker, update(1, 0, []))
    assert_receive {:subscribed, ^old_broker, name}

    assignment = [
      %Proto.ScalableAssignedSegment{segment_id: 1, segment_topic: "segment://public/default/orders/0000-ffff-1"}
    ]

    push_assignment(controller, old_broker, 11, 5, assignment)
    [worker] = Topology.workers(root)

    send(controller, {:scalable_topic_session_lost, old_broker, 11})
    assert_receive {:watched, @topic, ^controller, _opts, {:ok, ^new_broker, 2}}
    push(controller, new_broker, update(2, 5, []))
    assert_receive {:subscribed, ^new_broker, ^name}

    push_assignment(controller, old_broker, 11, 10, [])
    push_assignment(controller, new_broker, 12, 5, assignment)
    assert Topology.workers(root) == [worker]
  end

  test "keeps a completed stream worker stopped until its segment is assigned in a new mode" do
    broker = fake_broker()
    subscriber = fn _url, ^broker, _command, :test -> {:ok, broker, 2} end

    {root, controller} =
      start_scalable(
        [{:ok, broker, 1}],
        [consumer_type: :stream, subscription_name: "orders"],
        subscriber: subscriber
      )

    push(controller, broker, update(1, 0, []))
    segment = %Proto.ScalableAssignedSegment{segment_id: 0, segment_topic: "segment://public/default/orders/0000-ffff-0"}
    push_assignment(controller, broker, 2, 0, [segment])

    [{_key, {child, supervisor}}] = Enum.to_list(Root.stream_segments(root))
    [worker] = Topology.workers(root)
    GenServer.stop(worker)
    assert Topology.partition_worker(supervisor) == :undefined

    push_assignment(controller, broker, 2, 1, [segment])
    assert [{_key, {^child, ^supervisor}}] = Enum.to_list(Root.stream_segments(root))
    assert Topology.workers(root) == []

    shared = %{segment | bucket_ranges: [%Proto.IntRange{start: 0, end: 0xFFFF}]}
    push_assignment(controller, broker, 2, 2, [shared])
    assert %{0 => worker_opts} = segment_opts(root)
    assert worker_opts[:bucket_ranges] == shared.bucket_ranges
  end

  test "replaces a worker released while its controller restarted" do
    broker = fake_broker()
    subscriber = fn _url, ^broker, _command, :test -> {:ok, broker, 2} end

    {root, controller} =
      start_scalable(
        [{:ok, broker, 1}],
        [consumer_type: :stream, subscription_name: "orders"],
        subscriber: subscriber
      )

    push(controller, broker, update(1, 0, []))
    segment = %Proto.ScalableAssignedSegment{segment_id: 0, segment_topic: "segment://public/default/orders/0000-ffff-0"}
    push_assignment(controller, broker, 2, 0, [segment])
    [worker] = Topology.workers(root)

    shared = %{segment | bucket_ranges: [%Proto.IntRange{start: 0, end: 0xFFFF}]}
    push_assignment(controller, broker, 2, 1, [shared])

    assert_receive {:assignment, ^worker, :revoked}

    # The drain completes after the controller that requested it is gone, and in the same mode
    # as before: the new controller must still tell the released worker from a completed one.
    monitor = Process.monitor(controller)
    Process.exit(controller, :kill)
    assert_receive {:DOWN, ^monitor, :process, ^controller, :killed}
    send(worker, :release)
    :sys.get_state(worker)

    assert_receive {:watched, @topic, restarted, _opts, {:ok, ^broker, 1}} when restarted != controller
    push(restarted, broker, update(1, 0, []))
    ref = Process.monitor(worker)
    push_assignment(restarted, broker, 2, 1, [segment])
    assert_receive {:DOWN, ^ref, :process, ^worker, :shutdown}

    assert :ok = Topology.await_ready(root, 1_000)
    assert %{0 => worker_opts} = segment_opts(root)
    assert worker_opts[:bucket_ranges] == []
    refute Topology.workers(root) == [worker]
  end

  test "replaces a released stream worker in the segment's new mode" do
    broker = fake_broker()
    subscriber = fn _url, ^broker, _command, :test -> {:ok, broker, 2} end

    {root, controller} =
      start_scalable(
        [{:ok, broker, 1}],
        [consumer_type: :stream, subscription_name: "orders"],
        subscriber: subscriber
      )

    push(controller, broker, update(1, 0, []))

    segment = %Proto.ScalableAssignedSegment{
      segment_id: 0,
      segment_topic: "segment://public/default/orders/0000-ffff-0"
    }

    push_assignment(controller, broker, 2, 0, [segment])
    [worker] = Topology.workers(root)

    shared = %{segment | bucket_ranges: [%Proto.IntRange{start: 0, end: 0xFFFF}]}
    push_assignment(controller, broker, 2, 1, [shared])
    assert_receive {:assignment, ^worker, :revoked}
    assert GenServer.call(controller, :status) == :initializing

    release(controller, worker)
    assert :ok = Topology.await_ready(root, 1_000)
    assert %{0 => worker_opts} = segment_opts(root)
    assert worker_opts[:subscription_type] == :key_shared
    assert worker_opts[:bucket_ranges] == shared.bucket_ranges
  end

  test "reports each assignment it applies and each segment it removes as a reconciliation" do
    listen_reconciliation()
    broker = fake_broker()
    subscriber = fn _url, ^broker, _command, :test -> {:ok, broker, 2} end

    {root, controller} =
      start_scalable([{:ok, broker, 1}], [consumer_type: :stream, subscription_name: "orders"], subscriber: subscriber)

    push(controller, broker, update(1, 0, []))
    segment = %Proto.ScalableAssignedSegment{segment_id: 0, segment_topic: "segment://public/default/orders/0000-ffff-0"}

    push_assignment(controller, broker, 2, 0, [segment])
    assert_receive {:reconciled, ^controller, %{epoch: 0, desired_segment_count: 1, added_segments: [0]}}
    [worker] = Topology.workers(root)

    # The segment waits in its old mode until its worker releases it.
    shared = %{segment | bucket_ranges: [%Proto.IntRange{start: 0, end: 0xFFFF}]}
    push_assignment(controller, broker, 2, 1, [shared])
    assert_receive {:reconciled, ^controller, %{epoch: 1, added_segments: [], removed_segments: []}}
    refute_received {:reconciled, ^controller, _metadata}

    release(controller, worker)
    assert_received {:reconciled, ^controller, %{added_segments: [], removed_segments: [0]}}
    assert_received {:reconciled, ^controller, %{epoch: 1, added_segments: [0], removed_segments: []}}
  end

  test "tells a restarted stream worker its status, so a revoked segment is never reattached" do
    broker = fake_broker()
    subscriber = fn _url, ^broker, _command, :test -> {:ok, broker, 2} end

    {root, controller} =
      start_scalable(
        [{:ok, broker, 1}],
        [consumer_type: :stream, subscription_name: "orders"],
        subscriber: subscriber
      )

    push(controller, broker, update(1, 0, []))
    segment = %Proto.ScalableAssignedSegment{segment_id: 0, segment_topic: "segment://public/default/orders/0000-ffff-0"}
    push_assignment(controller, broker, 2, 0, [segment])
    [worker] = Topology.workers(root)
    assert_receive {:assignment, ^worker, :assigned}

    Process.exit(worker, :kill)
    assert_receive {:assignment, restarted, :assigned} when restarted != worker

    # It fails while draining a revoked segment, and its replacement is told the segment is gone.
    push_assignment(controller, broker, 2, 1, [])
    assert_receive {:assignment, ^restarted, :revoked}
    Process.exit(restarted, :kill)
    assert_receive {:assignment, replacement, :revoked} when replacement not in [worker, restarted]

    release(controller, replacement)
    assert :ok = Topology.await_ready(root, 1_000)
    assert Topology.workers(root) == []
  end

  # The worker reports its release to its controller, which takes it out of the tree.
  defp release(controller, worker) do
    ref = Process.monitor(worker)
    send(worker, :release)
    assert_receive {:DOWN, ^ref, :process, ^worker, :shutdown}
    :sys.get_state(controller)
  end

  defp push_assignment(controller, broker, id, epoch, segments) do
    assignment = %Proto.ScalableConsumerAssignment{layout_epoch: epoch, segments: segments}
    send(controller, {:scalable_assignment, broker, id, assignment})
    :sys.get_state(controller)
  end

  test "logs and ignores a message it does not expect, for every scalable strategy" do
    for {start, kind} <- [
          {&start_scalable/1, :queue},
          {&start_producer/1, :producer},
          {&start_scalable(&1, consumer_type: :stream, subscription_name: "orders"), :stream}
        ] do
      broker = fake_broker()
      {root, controller} = start.([{:ok, broker, 1}])

      log =
        capture_log(fn ->
          send(controller, {:unexpected, kind})
          :sys.get_state(controller)
        end)

      assert log =~ "received an unexpected message: {:unexpected, #{inspect(kind)}}"
      assert controller(root) == controller
    end
  end

  test "consumes every segment of the layout, each on the topic backing it" do
    broker = fake_broker()
    {root, controller} = start_scalable([{:ok, broker, 1}])
    assert_receive {:watched, @topic, ^controller, opts, _answer}
    assert Keyword.fetch!(opts, :create_if_missing)

    assert {:error, :timeout} = Topology.await_ready(root, 50)

    push(controller, broker, update(1, 0, [segment(0, 0x0000, 0x7FFF), segment(1, 0x8000, 0xFFFF)]))

    assert :ok = Topology.await_ready(root, 1_000)
    assert GenServer.call(controller, :status) == {:ready, :scalable}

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
    assert GenServer.call(controller, :status) == {:ready, :scalable}
  end

  # The broker gives an active legacy segment the time of each lookup as its creation time.
  test "a queue consumer of a regular topic keeps the worker of each partition until a migration seals it" do
    regular = "persistent://public/default/orders"
    partition = regular <> "-partition-0"
    broker = fake_broker()
    {root, controller} = start_scalable([{:ok, broker, 1}], topic: regular, consumer_type: :queue)
    assert_receive {:watched, ^regular, ^controller, _opts, _answer}

    push(controller, broker, update(1, 0, [legacy(0, partition, :ACTIVE, 1_000)]))
    [{0, worker}] = Topology.partitions(root)
    assert %{topic: ^partition, regular_topic?: true, force_create_topic: true} = root |> segment_opts() |> opts_of(0)

    push(controller, broker, update(1, 0, [legacy(0, partition, :ACTIVE, 3_000)]))
    assert [{0, ^worker}] = Topology.partitions(root)

    migrated = [legacy(0, partition, :SEALED, 5_000), segment(1, 0x0000, 0x7FFF), segment(2, 0x8000, 0xFFFF)]
    push(controller, broker, update(1, 0, migrated))

    assert root |> Topology.partitions() |> Enum.map(&elem(&1, 0)) |> Enum.sort() == [0, 1, 2]
    refute {0, worker} in Topology.partitions(root)
    opts = segment_opts(root)
    assert %{topic: ^partition, regular_topic?: false, force_create_topic: false} = opts_of(opts, 0)
    assert %{regular_topic?: false, force_create_topic: false} = opts_of(opts, 1)
  end

  test "a legacy segment's worker restarted by a migration does not seek again" do
    regular = "persistent://public/default/orders"
    broker = fake_broker()

    {root, controller} =
      start_scalable([{:ok, broker, 1}], topic: regular, consumer_type: :queue, start_timestamp: 1_000)

    push(controller, broker, update(1, 0, [legacy(0, regular, :ACTIVE, 1_000)]))
    latch = root |> segment_opts() |> opts_of(0) |> Map.fetch!(:seek_latch)

    push(controller, broker, update(1, 0, [legacy(0, regular, :SEALED, 5_000), segment(1, 0x0000, 0xFFFF)]))

    opts = segment_opts(root)
    assert %{seek_latch: ^latch} = opts_of(opts, 0)
    refute opts_of(opts, 1).seek_latch == latch
  end

  test "watches a migrated regular topic by its scalable name from then on" do
    regular = "persistent://public/default/orders"
    broker = fake_broker()
    {_root, controller} = start_scalable([{:ok, broker, 1}, {:ok, broker, 2}], topic: regular, consumer_type: :queue)
    assert_receive {:watched, ^regular, ^controller, _opts, _answer}

    push(controller, broker, update(1, 0, [legacy(0, regular, :ACTIVE, 1_000)]))
    send(controller, {:scalable_topic_session_lost, broker, 1})
    assert_receive {:watched, ^regular, ^controller, _opts, _answer}, 1_000

    push(controller, broker, update(2, 0, [legacy(0, regular, :SEALED, 5_000), segment(1, 0x0000, 0xFFFF)]))
    send(controller, {:scalable_topic_session_lost, broker, 2})
    assert_receive {:watched, @topic, ^controller, _opts, _answer}, 1_000
  end

  test "replaces a legacy segment's worker when its id comes back wrapping another topic" do
    regular = "persistent://public/default/orders"
    broker = fake_broker()
    {root, controller} = start_scalable([{:ok, broker, 1}], topic: regular, consumer_type: :queue)
    push(controller, broker, update(1, 0, [legacy(0, regular, :ACTIVE, 1_000)]))
    [{0, worker}] = Topology.partitions(root)

    push(controller, broker, update(1, 0, [legacy(0, regular <> "-partition-0", :ACTIVE, 1_000)]))

    assert [{0, replaced}] = Topology.partitions(root)
    assert replaced != worker
    assert %{topic: "persistent://public/default/orders-partition-0"} = root |> segment_opts() |> opts_of(0)
  end

  test "refuses a layout whose segments it cannot name, without a resolved topic" do
    regular = "persistent://public/default/orders"
    broker = fake_broker()
    {_root, controller} = start_scalable([{:ok, broker, 1}], topic: regular, consumer_type: :queue)
    ref = Process.monitor(controller)

    update = %{update(1, 0, [segment(0, 0x0000, 0xFFFF)]) | resolved_topic_name: nil}
    send(controller, {:scalable_topic_update, broker, update})

    assert_receive {:DOWN, ^ref, :process, ^controller, :malformed_scalable_topic_update}, 1_000
  end

  test "a sealed legacy segment's worker never creates its topic" do
    broker = fake_broker()
    {root, controller} = start_scalable([{:ok, broker, 1}])
    push(controller, broker, update(1, 0, [legacy(0, "persistent://public/default/orders", :SEALED, 1_000)]))

    assert root |> segment_opts() |> Map.fetch!(0) |> Keyword.fetch!(:force_create_topic) == false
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
    assert GenServer.call(controller, :status) == {:ready, :scalable}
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
    assert GenServer.call(controller, :status) == {:ready, :scalable}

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
    assert_malformed(update(1, 0, [%Proto.SegmentInfoProto{segment_id: 0}]))
  end

  test "stops on a layout without an epoch" do
    assert_malformed(update(1, nil, [segment(0, 0x0000, 0xFFFF)]))
  end

  defp assert_malformed(layout) do
    broker = fake_broker()
    opts = [topic: @topic, name: @name, client: :test, partition_discovery_interval_ms: false]
    config = %{worker: OptsWorker, kind: :consumers, opts: opts}

    {:ok, controller} = GenServer.start(Controller, {self(), config, [watcher: watcher(self(), [{:ok, broker, 1}])]})
    assert_receive {:watched, _topic, ^controller, _opts, _answer}
    ref = Process.monitor(controller)

    capture_log(fn ->
      send(controller, {:scalable_topic_update, broker, layout})
      assert_receive {:DOWN, ^ref, :process, ^controller, :malformed_scalable_topic_update}, 1_000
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

  test "watches again on an older layout from the same session, and keeps consuming the newer one" do
    broker = fake_broker()
    {root, controller} = start_scalable([{:ok, broker, 1}, {:ok, broker, 2}])
    split = [segment(0, 0x0000, 0xFFFF, :SEALED), segment(1, 0x0000, 0x7FFF), segment(2, 0x8000, 0xFFFF)]
    push(controller, broker, update(1, 1, split))
    workers = Topology.partitions(root)

    # A late first snapshot, from before the split.
    push(controller, broker, update(1, 0, [segment(0, 0x0000, 0xFFFF)]))
    assert_receive {:watched, @topic, ^controller, _opts, {:ok, ^broker, 2}}
    assert Topology.partitions(root) == workers

    push(controller, broker, update(2, 2, [segment(1, 0x0000, 0x7FFF), segment(2, 0x8000, 0xFFFF)]))
    assert root |> Topology.partitions() |> Enum.map(&elem(&1, 0)) |> Enum.sort() == [1, 2]
    assert GenServer.call(controller, :status) == {:ready, :scalable}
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
    assert GenServer.call(controller, :status) == {:ready, :scalable}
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

  describe "a producer" do
    test "keeps a worker on each active segment, and tells its router the layout" do
      broker = fake_broker()
      {root, controller} = start_producer([{:ok, broker, 1}])
      push(controller, broker, update(1, 0, [segment(0, 0x0000, 0x7FFF), segment(1, 0x8000, 0xFFFF)]))

      assert :ok = Topology.await_ready(root, 1_000)
      assert routed(root) == [{0, 1_000}, {1, 1_000}]

      assert Enum.sort(
               for {{:segment, id, created_at}, _pid, _type, _modules} <- Supervisor.which_children(root),
                   do: {id, created_at}
             ) ==
               [{0, 1_000}, {1, 1_000}]
    end

    test "tells its router the partitions of a regular topic, until a migration seals them" do
      regular = "persistent://public/default/orders"
      broker = fake_broker()
      opts = [topic: regular, producer_type: :scalable, send_timeout: 30_000, max_pending_messages: 10]
      {root, controller} = start_root(SegmentWorker, :producers, [{:ok, broker, 1}], opts, [])
      partitions = for index <- 0..1, do: Pulsar.Topic.partition(regular, index)

      push(controller, broker, update(1, 0, Enum.with_index(partitions, &legacy(&2, &1, :ACTIVE, 1_000))))
      assert :ok = Topology.await_ready(root, 1_000)
      assert ranges(root) == [{:partition, 0}, {:partition, 1}]

      sealed = Enum.with_index(partitions, &legacy(&2, &1, :SEALED, 5_000))
      push(controller, broker, update(1, 1, sealed ++ [segment(2, 0x0000, 0x7FFF), segment(3, 0x8000, 0xFFFF)]))
      assert ranges(root) == [{0x0000, 0x7FFF}, {0x8000, 0xFFFF}]
    end

    # Both have epoch 0: the session's first snapshot, overtaken by the migration, comes last.
    test "watches again a layout from before a migration it has applied" do
      regular = "persistent://public/default/orders"
      broker = fake_broker()
      opts = [topic: regular, producer_type: :scalable, send_timeout: 30_000, max_pending_messages: 10]
      {root, controller} = start_root(SegmentWorker, :producers, [{:ok, broker, 1}, {:ok, broker, 2}], opts, [])
      assert_receive {:watched, ^regular, ^controller, _opts, _answer}

      migrated = [legacy(0, regular, :SEALED, 5_000), segment(1, 0x0000, 0x7FFF), segment(2, 0x8000, 0xFFFF)]
      push(controller, broker, update(1, 0, migrated))
      assert ranges(root) == [{0x0000, 0x7FFF}, {0x8000, 0xFFFF}]

      push(controller, broker, update(1, 0, [legacy(0, regular, :ACTIVE, 1_000)]))
      assert_receive {:watched, @topic, ^controller, _opts, _answer}, 1_000
      assert ranges(root) == [{0x0000, 0x7FFF}, {0x8000, 0xFFFF}]
    end

    test "gives each segment's worker the entry buckets its layout splits it into" do
      broker = fake_broker()
      {root, controller} = start_producer([{:ok, broker, 1}])
      bucketed = %{segment(0, 0x0000, 0xFFFF) | entry_bucket_splits: [16_384, 32_768, 49_152]}
      push(controller, broker, update(1, 0, [bucketed]))

      [{0, worker}] = Topology.partitions(root)
      assert worker |> :sys.get_state() |> Keyword.fetch!(:entry_bucket_splits) == [16_384, 32_768, 49_152]
    end

    test "removes a sealed segment once its worker has handed back" do
      broker = fake_broker()
      {root, controller} = start_producer([{:ok, broker, 1}])
      push(controller, broker, update(1, 0, [segment(0, 0x0000, 0xFFFF)]))
      [{0, sealed}] = Topology.partitions(root)

      split = [segment(0, 0x0000, 0xFFFF, :SEALED), segment(1, 0x0000, 0x7FFF), segment(2, 0x8000, 0xFFFF)]
      push(controller, broker, update(1, 1, split))
      assert_receive {:sealed, 0, ^sealed}

      # The router has heard the worker hand back, and told the controller.
      :sys.get_state(router(root))
      :sys.get_state(controller)

      assert root |> Topology.partitions() |> Enum.map(&elem(&1, 0)) |> Enum.sort() == [1, 2]
      assert routed(root) == [{1, 1_000}, {2, 1_000}]
      assert :ok = Topology.await_ready(root, 1_000)
    end

    test "reports each layout it applies and each segment it removes as a reconciliation" do
      listen_reconciliation()
      broker = fake_broker()
      {_root, controller} = start_producer([{:ok, broker, 1}])

      push(controller, broker, update(1, 0, [segment(0, 0x0000, 0xFFFF)]))
      assert_receive {:reconciled, ^controller, %{epoch: 0, desired_segment_count: 1, added_segments: [0]}}

      split = [segment(0, 0x0000, 0xFFFF, :SEALED), segment(1, 0x0000, 0x7FFF), segment(2, 0x8000, 0xFFFF)]
      push(controller, broker, update(1, 1, split))
      assert_receive {:reconciled, ^controller, %{epoch: 1, desired_segment_count: 2, added_segments: added}}
      assert Enum.sort(added) == [1, 2]
      assert_receive {:reconciled, ^controller, %{removed_segments: [0]}}
    end

    test "logs that it is ready once, not on each layout" do
      broker = fake_broker()

      opts = [topic: @topic <> "-ready", producer_type: :scalable, send_timeout: 30_000, max_pending_messages: 10]
      {root, controller} = start_root(SegmentWorker, :producers, [{:ok, broker, 1}], opts, [])

      log = capture_log(fn -> push(controller, broker, update(1, 0, [segment(0, 0x0000, 0xFFFF)])) end)
      assert :ok = Topology.await_ready(root, 1_000)
      assert log =~ "Topology for #{@topic}-ready is ready: {:ready, :scalable}"
      assert log =~ "Topology reconciliation for #{@topic}-ready changed topology: added_segments=[0]"

      split = [segment(0, 0x0000, 0xFFFF, :SEALED), segment(1, 0x0000, 0x7FFF), segment(2, 0x8000, 0xFFFF)]

      log =
        capture_log(fn ->
          push(controller, broker, update(1, 1, split))
          assert_receive {:sealed, 0, _worker}
          :sys.get_state(router(root))
          :sys.get_state(controller)
        end)

      refute log =~ "is ready"
    end

    test "has a segment the layout dropped unseen hand back before removing it" do
      broker = fake_broker()
      {root, controller} = start_producer([{:ok, broker, 1}])
      push(controller, broker, update(1, 0, [segment(0, 0x0000, 0xFFFF)]))
      [{0, worker}] = Topology.partitions(root)

      # The watch missed the split, and the broker has since dropped the sealed segment.
      push(controller, broker, update(1, 2, [segment(1, 0x0000, 0x7FFF), segment(2, 0x8000, 0xFFFF)]))
      assert_receive {:sealed, 0, ^worker}

      :sys.get_state(router(root))
      :sys.get_state(controller)
      assert root |> Topology.partitions() |> Enum.map(&elem(&1, 0)) |> Enum.sort() == [1, 2]
    end

    test "watches again on an older layout from the same session, and keeps the newer one meanwhile" do
      broker = fake_broker()
      {root, controller} = start_producer([{:ok, broker, 1}, {:ok, broker, 2}])
      split = [segment(0, 0x0000, 0xFFFF, :SEALED), segment(1, 0x0000, 0x7FFF), segment(2, 0x8000, 0xFFFF)]
      push(controller, broker, update(1, 1, split))

      # A late first snapshot, from before the split.
      push(controller, broker, update(1, 0, [segment(0, 0x0000, 0xFFFF)]))
      assert_receive {:watched, @topic, ^controller, _opts, {:ok, ^broker, 2}}
      assert routed(root) == [{1, 1_000}, {2, 1_000}]

      push(controller, broker, update(2, 1, split))
      assert routed(root) == [{1, 1_000}, {2, 1_000}]
      assert GenServer.call(controller, :status) == {:ready, :scalable}
    end

    test "follows a topic created again, once it has watched it again" do
      broker = fake_broker()
      {root, controller} = start_producer([{:ok, broker, 1}, {:ok, broker, 2}])
      split = [segment(0, 0x0000, 0xFFFF, :SEALED), segment(1, 0x0000, 0x7FFF), segment(2, 0x8000, 0xFFFF)]
      push(controller, broker, update(1, 1, split))

      recreated = [segment(0, 0x0000, 0xFFFF, :ACTIVE, 2_000)]
      push(controller, broker, update(1, 0, recreated))
      assert_receive {:watched, @topic, ^controller, _opts, {:ok, ^broker, 2}}

      push(controller, broker, update(2, 0, recreated))
      assert GenServer.call(controller, :status) == {:ready, :scalable}
      assert {0, 2_000} in routed(root)
    end

    test "tells a restarted router the layout it last applied, without waiting for another" do
      broker = fake_broker()
      {root, controller} = start_producer([{:ok, broker, 1}])
      push(controller, broker, update(1, 0, [segment(0, 0x0000, 0xFFFF)]))
      old = router(root)

      ref = Process.monitor(old)
      Process.exit(old, :kill)
      assert_receive {:DOWN, ^ref, :process, ^old, :killed}

      # Ready only once the new router knows a worker for every active segment.
      assert :ok = Topology.await_ready(root, :producers, timeout: 2_000)
      refute router(root) == old
      assert routed(root) == [{0, 1_000}]
    end

    test "replaces a segment whose id comes back in a topic created again" do
      old_broker = fake_broker()
      new_broker = fake_broker()
      {root, controller} = start_producer([{:ok, old_broker, 1}, {:ok, new_broker, 2}])
      push(controller, old_broker, update(1, 0, [segment(0, 0x0000, 0xFFFF, :ACTIVE, 1_000)]))
      [{0, old_worker}] = Topology.partitions(root)

      capture_log(fn ->
        send(controller, {:scalable_topic_session_lost, old_broker, 1})
        assert_receive {:watched, _topic, ^controller, _opts, {:ok, ^new_broker, 2}}, 1_000
      end)

      push(controller, new_broker, update(2, 0, [segment(0, 0x0000, 0xFFFF, :ACTIVE, 2_000)]))

      # The old segment hands back first, as any other that leaves the layout.
      assert_receive {:sealed, 0, ^old_worker}
      :sys.get_state(router(root))
      :sys.get_state(controller)

      assert [{0, new_worker}] = Topology.partitions(root)
      refute new_worker == old_worker
      assert routed(root) == [{0, 2_000}]
    end
  end
end
