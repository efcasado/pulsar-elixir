defmodule Pulsar.Topology.ScalableTest do
  use ExUnit.Case, async: true

  import ExUnit.CaptureLog

  alias Pulsar.Protocol.Binary.Pulsar.Proto
  alias Pulsar.Test.Support.Utils
  alias Pulsar.Topology
  alias Pulsar.Topology.Controller
  alias Pulsar.Topology.Root

  @topic "topic://public/default/orders"
  @regular_topic "persistent://public/default/orders"
  @name "orders-billing"
  @key_shared_buckets [%Proto.IntRange{start: 0, end: 0xFFFF}]
  @subscription_session 2

  defmodule FakeConsumerWorker do
    @moduledoc false
    use GenServer, restart: :transient

    def start_link(opts), do: GenServer.start_link(__MODULE__, opts)
    def init(opts), do: {:ok, %{opts: opts, controller: nil, released?: false}}
    def handle_call(:opts, _from, state), do: {:reply, state.opts, state}

    def handle_info({:segment_assignment, status, controller}, state) do
      test = state.opts[:init_args]
      send(test, {:assignment, self(), status})
      if state.released?, do: send(controller, {:segment_released, self()})
      {:noreply, %{state | controller: controller}}
    end

    def handle_info(:release, state) do
      send(state.controller, {:segment_released, self()})
      {:noreply, %{state | released?: true}}
    end
  end

  defmodule FakeProducerWorker do
    @moduledoc false
    use GenServer

    def start_link(opts), do: GenServer.start_link(__MODULE__, opts)
    def init(opts), do: {:ok, opts}
    def handle_call(:ready?, _from, opts), do: {:reply, true, opts}
    def handle_call(:opts, _from, opts), do: {:reply, opts, opts}

    def handle_cast({:send_message, payload, _send_opts, from, _taken_at, _admission}, opts) do
      GenServer.reply(from, {:ok, payload})
      {:noreply, opts}
    end

    def handle_info({:segment_sealed, router}, opts) do
      test = opts[:init_args]
      send(router, {:handed_back, self()})
      send(test, {:sealed, opts[:segment], self()})
      {:noreply, opts}
    end
  end

  describe "a queue consumer" do
    test "consumes every segment of the layout, each on the topic backing it" do
      broker = fake_broker()
      {root, controller} = start_consumer([{:ok, broker, 1}])
      assert_receive {:watched, @topic, ^controller, watch_opts, _answer}
      assert watch_opts[:create_if_missing]
      assert {:error, :timeout} = Topology.await_ready(root, 50)

      push_layout(controller, broker, 1, 0, [segment(0, 0x0000, 0x7FFF), segment(1, 0x8000, 0xFFFF)])

      assert :ok = Topology.await_ready(root, 1_000)
      assert GenServer.call(controller, :status) == {:ready, :scalable}

      assert %{
               0 => %{
                 topic: "segment://public/default/orders/0000-7fff-0",
                 base_topic: @topic,
                 segment: 0,
                 partition: nil,
                 name: "orders-billing-segment-0-1",
                 force_create_topic: false
               },
               1 => %{
                 topic: "segment://public/default/orders/8000-ffff-1",
                 base_topic: @topic,
                 segment: 1,
                 partition: nil,
                 name: "orders-billing-segment-1-1",
                 force_create_topic: false
               }
             } = segment_opts(root)
    end

    test "keeps a sealed segment and its worker when a split adds its children" do
      broker = fake_broker()
      {root, controller} = start_consumer([{:ok, broker, 1}])
      push_layout(controller, broker, 1, 0, [segment(0, 0x0000, 0xFFFF)])
      [{0, sealed_worker}] = Topology.partitions(root)

      push_layout(controller, broker, 1, 1, [
        segment(0, 0x0000, 0xFFFF, :SEALED),
        segment(1, 0x0000, 0x7FFF),
        segment(2, 0x8000, 0xFFFF)
      ])

      assert segment_ids(root) == [0, 1, 2]
      assert {0, sealed_worker} in Topology.partitions(root)
      assert GenServer.call(controller, :status) == {:ready, :scalable}
    end

    test "stops consuming a segment once it leaves the layout" do
      broker = fake_broker()
      {root, controller} = start_consumer([{:ok, broker, 1}])

      push_layout(controller, broker, 1, 1, [
        segment(0, 0x0000, 0xFFFF, :SEALED),
        segment(1, 0x0000, 0x7FFF),
        segment(2, 0x8000, 0xFFFF)
      ])

      push_layout(controller, broker, 1, 2, [segment(1, 0x0000, 0x7FFF), segment(2, 0x8000, 0xFFFF)])

      assert segment_ids(root) == [1, 2]
      refute Enum.any?(Supervisor.which_children(root), &match?({{:segment, 0, _topic}, _pid, _type, _modules}, &1))
    end

    test "changes nothing for a layout the broker repeats" do
      broker = fake_broker()
      {root, controller} = start_consumer([{:ok, broker, 1}])

      split = [segment(0, 0x0000, 0xFFFF, :SEALED), segment(1, 0x0000, 0x7FFF), segment(2, 0x8000, 0xFFFF)]
      push_layout(controller, broker, 1, 1, split)
      workers = Topology.partitions(root)

      push_layout(controller, broker, 1, 1, split)

      assert Topology.partitions(root) == workers
      assert GenServer.call(controller, :status) == {:ready, :scalable}
    end

    test "consumes a segment in a state it does not know, and keeps one that moves into such a state" do
      broker = fake_broker()
      {root, controller} = start_consumer([{:ok, broker, 1}])
      push_layout(controller, broker, 1, 0, [segment(0, 0x0000, 0x7FFF), segment(1, 0x8000, 0xFFFF, 7)])
      assert segment_ids(root) == [0, 1]
      workers = Topology.partitions(root)

      push_layout(controller, broker, 1, 1, [segment(0, 0x0000, 0x7FFF, 7), segment(1, 0x8000, 0xFFFF, 7)])

      assert Topology.partitions(root) == workers
    end

    test "starts a segment created after startup at the configured position" do
      broker = fake_broker()
      {root, controller} = start_consumer([{:ok, broker, 1}], initial_position: :latest, start_timestamp: 1_000)
      push_layout(controller, broker, 1, 0, [segment(0, 0x0000, 0xFFFF)])

      push_layout(controller, broker, 1, 1, [
        segment(0, 0x0000, 0xFFFF, :SEALED),
        segment(1, 0x0000, 0x7FFF),
        segment(2, 0x8000, 0xFFFF)
      ])

      assert %{
               0 => %{initial_position: :latest, start_timestamp: 1_000},
               1 => %{initial_position: :latest, start_timestamp: 1_000},
               2 => %{initial_position: :latest, start_timestamp: 1_000}
             } = segment_opts(root)
    end

    test "replaces a segment whose id and hash range come back with another creation time, as in a topic created again" do
      old_broker = fake_broker()
      new_broker = fake_broker()
      {root, controller} = start_consumer([{:ok, old_broker, 1}, {:ok, new_broker, 2}])
      push_layout(controller, old_broker, 1, 0, [segment(0, 0x0000, 0xFFFF, :ACTIVE, created_at: 1_000)])
      [{0, old_worker}] = Topology.partitions(root)

      capture_log(fn ->
        send(controller, {:scalable_topic_session_lost, old_broker, 1})
        assert_receive {:watched, _topic, ^controller, _opts, {:ok, ^new_broker, 2}}, 1_000
      end)

      push_layout(controller, new_broker, 2, 0, [segment(0, 0x0000, 0xFFFF, :ACTIVE, created_at: 2_000)])

      assert [{0, new_worker}] = Topology.partitions(root)
      refute new_worker == old_worker
      refute Process.alive?(old_worker)
    end

    test "keeps the workers still running when its controller restarts" do
      broker = fake_broker()
      {root, controller} = start_consumer([{:ok, broker, 1}])

      push_layout(controller, broker, 1, 1, [
        segment(0, 0x0000, 0xFFFF, :SEALED),
        segment(1, 0x0000, 0x7FFF),
        segment(2, 0x8000, 0xFFFF)
      ])

      workers = Map.new(Topology.partitions(root))

      capture_log(fn ->
        Process.exit(controller, :kill)
        assert_receive {:watched, _topic, restarted_controller, _opts, _answer} when restarted_controller != controller
        push_layout(restarted_controller, broker, 1, 2, [segment(1, 0x0000, 0x7FFF), segment(2, 0x8000, 0xFFFF)])
      end)

      assert Map.new(Topology.partitions(root)) == Map.take(workers, [1, 2])
    end

    test "never creates the topic of a sealed legacy segment" do
      broker = fake_broker()
      {root, controller} = start_consumer([{:ok, broker, 1}])

      push_layout(controller, broker, 1, 0, [legacy(0, @regular_topic, :SEALED)])

      assert %{0 => %{force_create_topic: false}} = segment_opts(root)
    end

    test "logs and ignores a message it does not expect" do
      {root, controller} = start_consumer([{:ok, fake_broker(), 1}])

      log =
        capture_log(fn ->
          send(controller, :unexpected)
          :sys.get_state(controller)
        end)

      assert log =~ "received an unexpected message: :unexpected"
      assert Utils.controller(root) == controller
    end
  end

  describe "a queue consumer of a regular topic" do
    test "keeps the worker of each partition, whatever creation time the broker gives it, until a migration seals it" do
      partition = "persistent://public/default/orders-partition-0"
      broker = fake_broker()
      {root, controller} = start_consumer([{:ok, broker, 1}], topic: @regular_topic, consumer_type: :queue)
      assert_receive {:watched, @regular_topic, ^controller, _opts, _answer}

      push_layout(controller, broker, 1, 0, [legacy(0, partition, :ACTIVE, created_at: 1_000)])
      [{0, worker}] = Topology.partitions(root)
      assert %{0 => %{topic: ^partition, regular_topic?: true, force_create_topic: true}} = segment_opts(root)

      push_layout(controller, broker, 1, 0, [legacy(0, partition, :ACTIVE, created_at: 3_000)])
      assert [{0, ^worker}] = Topology.partitions(root)

      push_layout(controller, broker, 1, 0, [
        legacy(0, partition, :SEALED, created_at: 5_000),
        segment(1, 0x0000, 0x7FFF),
        segment(2, 0x8000, 0xFFFF)
      ])

      assert segment_ids(root) == [0, 1, 2]
      refute {0, worker} in Topology.partitions(root)

      assert %{
               0 => %{topic: ^partition, regular_topic?: false, force_create_topic: false},
               1 => %{regular_topic?: false, force_create_topic: false}
             } = segment_opts(root)
    end

    test "does not seek again with the worker a migration restarts" do
      broker = fake_broker()

      {root, controller} =
        start_consumer([{:ok, broker, 1}], topic: @regular_topic, consumer_type: :queue, start_timestamp: 1_000)

      push_layout(controller, broker, 1, 0, [legacy(0, @regular_topic, :ACTIVE)])
      %{0 => %{seek_latch: latch}} = segment_opts(root)

      push_layout(controller, broker, 1, 0, [
        legacy(0, @regular_topic, :SEALED, created_at: 5_000),
        segment(1, 0x0000, 0xFFFF)
      ])

      assert %{0 => %{seek_latch: ^latch}, 1 => %{seek_latch: new_latch}} = segment_opts(root)
      refute new_latch == latch
    end

    test "is watched by its scalable name once migrated" do
      broker = fake_broker()

      {_root, controller} =
        start_consumer([{:ok, broker, 1}, {:ok, broker, 2}], topic: @regular_topic, consumer_type: :queue)

      assert_receive {:watched, @regular_topic, ^controller, _opts, _answer}

      push_layout(controller, broker, 1, 0, [legacy(0, @regular_topic, :ACTIVE)])
      send(controller, {:scalable_topic_session_lost, broker, 1})
      assert_receive {:watched, @regular_topic, ^controller, _opts, _answer}, 1_000

      push_layout(controller, broker, 2, 0, [
        legacy(0, @regular_topic, :SEALED, created_at: 5_000),
        segment(1, 0x0000, 0xFFFF)
      ])

      send(controller, {:scalable_topic_session_lost, broker, 2})
      assert_receive {:watched, @topic, ^controller, _opts, _answer}, 1_000
    end

    test "replaces a legacy segment's worker when its id comes back wrapping another topic" do
      broker = fake_broker()
      {root, controller} = start_consumer([{:ok, broker, 1}], topic: @regular_topic, consumer_type: :queue)
      push_layout(controller, broker, 1, 0, [legacy(0, @regular_topic, :ACTIVE)])
      [{0, worker}] = Topology.partitions(root)

      push_layout(controller, broker, 1, 0, [legacy(0, "persistent://public/default/orders-partition-0", :ACTIVE)])

      assert [{0, replacement}] = Topology.partitions(root)
      refute replacement == worker
      assert %{0 => %{topic: "persistent://public/default/orders-partition-0"}} = segment_opts(root)
    end

    test "refuses a layout without a resolved topic, as it cannot name its segments" do
      broker = fake_broker()
      {_root, controller} = start_consumer([{:ok, broker, 1}], topic: @regular_topic, consumer_type: :queue)
      ref = Process.monitor(controller)

      layout = %Proto.CommandScalableTopicUpdate{
        session_id: 1,
        dag: %Proto.ScalableTopicDAG{epoch: 0, segments: [segment(0, 0x0000, 0xFFFF)]},
        resolved_topic_name: nil
      }

      send(controller, {:scalable_topic_update, broker, layout})

      assert_receive {:DOWN, ^ref, :process, ^controller, :malformed_scalable_topic_update}, 1_000
    end
  end

  describe "watching a layout" do
    test "opens a new session when its connection is lost, keeps consuming meanwhile, and ignores the old session" do
      old_broker = fake_broker()
      new_broker = fake_broker()
      {root, controller} = start_consumer([{:ok, old_broker, 1}, {:ok, new_broker, 2}])
      push_layout(controller, old_broker, 1, 0, [segment(0, 0x0000, 0xFFFF)])
      workers = Topology.workers(root)

      capture_log(fn ->
        send(controller, {:scalable_topic_session_lost, old_broker, 1})
        assert_receive {:watched, @topic, ^controller, _opts, {:ok, ^new_broker, 2}}, 1_000
      end)

      assert Topology.workers(root) == workers
      assert GenServer.call(controller, :status) == {:ready, :scalable}

      push_layout(controller, old_broker, 1, 5, [segment(9, 0x0000, 0xFFFF)])
      assert segment_ids(root) == [0]

      push_layout(controller, new_broker, 2, 1, [segment(0, 0x0000, 0xFFFF, :SEALED), segment(1, 0x0000, 0xFFFF)])
      assert segment_ids(root) == [0, 1]
    end

    test "opens a new session when the broker it was on goes down" do
      old_broker = fake_broker()
      new_broker = fake_broker()
      {_root, controller} = start_consumer([{:ok, old_broker, 1}, {:ok, new_broker, 2}])
      assert_receive {:watched, _topic, ^controller, _opts, {:ok, ^old_broker, 1}}

      capture_log(fn ->
        Process.exit(old_broker, :kill)
        assert_receive {:watched, _topic, ^controller, _opts, {:ok, ^new_broker, 2}}, 1_000
      end)
    end

    test "retries a lookup the broker cannot serve yet" do
      broker = fake_broker()
      {root, controller} = start_consumer([{:ok, broker, 1}, {:ok, broker, 2}])
      refused = %Proto.CommandScalableTopicUpdate{session_id: 1, error: :ServiceNotReady, message: "not yet"}

      capture_log(fn ->
        send(controller, {:scalable_topic_update, broker, refused})
        assert_receive {:watched, _topic, ^controller, _opts, {:ok, ^broker, 2}}, 1_000
      end)

      push_layout(controller, broker, 2, 0, [segment(0, 0x0000, 0xFFFF)])
      assert :ok = Topology.await_ready(root, 1_000)
    end

    test "retries a watch that cannot reach a broker" do
      broker = fake_broker()

      capture_log(fn ->
        {_root, controller} = start_consumer([{:error, :no_broker_available}, {:ok, broker, 1}])
        assert_receive {:watched, _topic, ^controller, _opts, {:error, :no_broker_available}}
        assert_receive {:watched, _topic, ^controller, _opts, {:ok, ^broker, 1}}, 1_000
      end)
    end

    test "watches again while the broker refuses a topic it may not create" do
      broker = fake_broker()
      controller = start_unsupervised_controller([{:ok, broker, 1}, {:ok, broker, 2}], force_create_topic: false)
      assert_receive {:watched, _topic, ^controller, watch_opts, _answer}
      assert watch_opts[:create_if_missing] == false
      refused = %Proto.CommandScalableTopicUpdate{session_id: 1, error: :TopicNotFound, message: "not found"}

      capture_log(fn ->
        send(controller, {:scalable_topic_update, broker, refused})
        assert_receive {:watched, _topic, ^controller, _opts, {:ok, ^broker, 2}}, 1_000
      end)
    end

    test "stops on a layout it cannot read" do
      broker = fake_broker()
      controller = start_unsupervised_controller([{:ok, broker, 1}])
      assert_receive {:watched, _topic, ^controller, _opts, _answer}
      ref = Process.monitor(controller)

      layout = %Proto.CommandScalableTopicUpdate{
        session_id: 1,
        dag: %Proto.ScalableTopicDAG{epoch: 0, segments: [%Proto.SegmentInfoProto{segment_id: 0}]},
        resolved_topic_name: @topic
      }

      capture_log(fn ->
        send(controller, {:scalable_topic_update, broker, layout})
        assert_receive {:DOWN, ^ref, :process, ^controller, :malformed_scalable_topic_update}, 1_000
      end)
    end

    test "stops on a layout without an epoch" do
      broker = fake_broker()
      controller = start_unsupervised_controller([{:ok, broker, 1}])
      assert_receive {:watched, _topic, ^controller, _opts, _answer}
      ref = Process.monitor(controller)

      layout = %Proto.CommandScalableTopicUpdate{
        session_id: 1,
        dag: %Proto.ScalableTopicDAG{epoch: nil, segments: [segment(0, 0x0000, 0xFFFF)]},
        resolved_topic_name: @topic
      }

      capture_log(fn ->
        send(controller, {:scalable_topic_update, broker, layout})
        assert_receive {:DOWN, ^ref, :process, ^controller, :malformed_scalable_topic_update}, 1_000
      end)
    end

    test "gives up on a session that never sends a layout" do
      broker = fake_broker()

      capture_log(fn ->
        {_root, controller} = start_consumer([{:ok, broker, 1}, {:ok, broker, 2}], [], layout_timeout: 50)
        assert_receive {:watched, _topic, ^controller, _opts, {:ok, ^broker, 1}}
        assert_receive {:watched, _topic, ^controller, _opts, {:ok, ^broker, 2}}, 1_000
      end)
    end

    test "keeps a session that has sent a layout when its timeout arrives anyway" do
      broker = fake_broker()
      {_root, controller} = start_consumer([{:ok, broker, 1}, {:ok, broker, 2}])
      push_layout(controller, broker, 1, 0, [segment(0, 0x0000, 0xFFFF)])

      send(controller, {:layout_timeout, 1})

      assert %{session: %{id: 1}} = :sys.get_state(controller)
      refute_received {:watched, _topic, ^controller, _opts, {:ok, ^broker, 2}}
    end

    test "watches again on an older layout from the same session, and keeps consuming the newer one" do
      broker = fake_broker()
      {root, controller} = start_consumer([{:ok, broker, 1}, {:ok, broker, 2}])

      push_layout(controller, broker, 1, 1, [
        segment(0, 0x0000, 0xFFFF, :SEALED),
        segment(1, 0x0000, 0x7FFF),
        segment(2, 0x8000, 0xFFFF)
      ])

      workers = Topology.partitions(root)

      push_layout(controller, broker, 1, 0, [segment(0, 0x0000, 0xFFFF)])
      assert_receive {:watched, @topic, ^controller, _opts, {:ok, ^broker, 2}}
      assert Topology.partitions(root) == workers

      push_layout(controller, broker, 2, 2, [segment(1, 0x0000, 0x7FFF), segment(2, 0x8000, 0xFFFF)])
      assert segment_ids(root) == [1, 2]
      assert GenServer.call(controller, :status) == {:ready, :scalable}
    end

    test "applies a lower epoch from a new session, as for a topic created again" do
      old_broker = fake_broker()
      new_broker = fake_broker()
      {root, controller} = start_consumer([{:ok, old_broker, 1}, {:ok, new_broker, 2}])

      push_layout(controller, old_broker, 1, 3, [
        segment(0, 0x0000, 0xFFFF, :SEALED),
        segment(1, 0x0000, 0x7FFF),
        segment(2, 0x8000, 0xFFFF)
      ])

      capture_log(fn ->
        send(controller, {:scalable_topic_session_lost, old_broker, 1})
        assert_receive {:watched, _topic, ^controller, _opts, {:ok, ^new_broker, 2}}, 1_000
      end)

      push_layout(controller, new_broker, 2, 0, [segment(0, 0x0000, 0xFFFF)])

      assert segment_ids(root) == [0]
      assert GenServer.call(controller, :status) == {:ready, :scalable}
    end
  end

  describe "a stream consumer" do
    test "follows the assignments of its subscription's controller broker, assigned nothing or not, and ignores stale ones" do
      broker = fake_broker()
      controller_broker = fake_broker()
      test = self()

      subscriber = fn url, ^broker, command, :test ->
        send(test, {:subscribed, url, command})
        {:ok, controller_broker, @subscription_session}
      end

      {root, controller} =
        start_consumer([{:ok, broker, 1}], [consumer_type: :stream, subscription_name: "orders"], subscriber: subscriber)

      layout = %Proto.CommandScalableTopicUpdate{
        session_id: 1,
        dag: %Proto.ScalableTopicDAG{
          epoch: 0,
          segments: [segment(0, 0x0000, 0xFFFF)],
          controller_broker_url: "pulsar://controller-broker:6650"
        }
      }

      send(controller, {:scalable_topic_update, broker, layout})

      assert_receive {:subscribed, "pulsar://controller-broker:6650",
                      %Proto.CommandScalableTopicSubscribe{topic: @topic, subscription: "orders", consumer_type: :STREAM}}

      push_assignment(controller, controller_broker, @subscription_session, 3, [])
      assert :ok = Topology.await_ready(root, 1_000)
      assert Topology.workers(root) == []

      shared_segment = assigned_segment(9, @key_shared_buckets)
      push_assignment(controller, controller_broker, @subscription_session, 2, [shared_segment])
      assert Topology.workers(root) == []

      push_assignment(controller, controller_broker, @subscription_session, 3, [shared_segment])

      assert %{9 => %{subscription_type: :key_shared, ack_type: :individual, bucket_ranges: @key_shared_buckets}} =
               segment_opts(root)

      [worker] = Topology.workers(root)
      assert_receive {:assignment, ^worker, :assigned}

      push_assignment(controller, controller_broker, @subscription_session, 4, [shared_segment])
      assert Topology.workers(root) == [worker]
      refute_received {:assignment, ^worker, _status}

      push_assignment(controller, controller_broker, @subscription_session, 5, [])
      assert_receive {:assignment, ^worker, :revoked}
      assert GenServer.call(controller, :status) == :initializing

      release(controller, worker)
      assert :ok = Topology.await_ready(root, 1_000)
      assert Topology.workers(root) == []
    end

    test "subscribes again under the same name when the first assignment never comes" do
      broker = fake_broker()
      controller_broker = fake_broker()
      test = self()

      subscriber = fn _url, ^broker, command, :test ->
        send(test, {:subscribed, command.consumer_name})
        {:ok, controller_broker, System.unique_integer([:positive])}
      end

      {_root, controller} =
        start_consumer(
          [{:ok, broker, 1}, {:ok, broker, 2}],
          [consumer_type: :stream, subscription_name: "orders"],
          subscriber: subscriber,
          layout_timeout: 50
        )

      push_layout(controller, broker, 1, 0, [segment(0, 0x0000, 0xFFFF)])
      assert_receive {:subscribed, name}

      capture_log(fn -> assert_receive {:watched, @topic, ^controller, _opts, {:ok, ^broker, 2}}, 5_000 end)
      push_layout(controller, broker, 2, 0, [segment(0, 0x0000, 0xFFFF)])
      assert_receive {:subscribed, ^name}
    end

    test "subscribes again under the same name when its session is lost, and keeps its worker" do
      old_broker = fake_broker()
      new_broker = fake_broker()
      test = self()

      subscriber = fn _url, broker, command, :test ->
        send(test, {:subscribed, broker, command.consumer_name})
        subscription_session = if broker == old_broker, do: 11, else: 12
        {:ok, broker, subscription_session}
      end

      {root, controller} =
        start_consumer(
          [{:ok, old_broker, 1}, {:ok, new_broker, 2}],
          [consumer_type: :stream, subscription_name: "orders"],
          subscriber: subscriber
        )

      push_layout(controller, old_broker, 1, 0, [])
      assert_receive {:subscribed, ^old_broker, name}
      push_assignment(controller, old_broker, 11, 5, [assigned_segment(1)])
      [worker] = Topology.workers(root)

      send(controller, {:scalable_topic_session_lost, old_broker, 11})
      assert_receive {:watched, @topic, ^controller, _opts, {:ok, ^new_broker, 2}}
      push_layout(controller, new_broker, 2, 5, [])
      assert_receive {:subscribed, ^new_broker, ^name}

      push_assignment(controller, old_broker, 11, 10, [])
      push_assignment(controller, new_broker, 12, 5, [assigned_segment(1)])
      assert Topology.workers(root) == [worker]
    end

    test "subscribes again, once, when workers report their assigned segments gone, and keeps one assigned again" do
      old_broker = fake_broker()
      new_broker = fake_broker()
      test = self()

      subscriber = fn _url, broker, command, :test ->
        send(test, {:subscribed, command.consumer_name})
        {:ok, broker, if(broker == old_broker, do: 11, else: 12)}
      end

      {root, controller} =
        start_consumer(
          [{:ok, old_broker, 1}, {:ok, new_broker, 2}],
          [consumer_type: :stream, subscription_name: "orders"],
          subscriber: subscriber
        )

      push_layout(controller, old_broker, 1, 5, [])
      assert_receive {:subscribed, name}
      assert_receive {:watched, @topic, ^controller, _opts, {:ok, ^old_broker, 1}}
      push_assignment(controller, old_broker, 11, 5, [assigned_segment(0), assigned_segment(1)])
      %{0 => kept, 1 => replaced} = Map.new(Topology.partitions(root))
      assert_receive {:assignment, ^kept, :assigned}

      for worker <- [kept, replaced], do: send(controller, {:segment_gone, worker})
      assert_receive {:watched, @topic, ^controller, _opts, {:ok, ^new_broker, 2}}
      :sys.get_state(controller)
      refute_received {:watched, @topic, ^controller, _opts, _answer}

      push_layout(controller, new_broker, 2, 0, [])
      assert_receive {:subscribed, ^name}
      send(controller, {:segment_gone, kept})
      push_assignment(controller, new_broker, 12, 0, [assigned_segment(0)])
      assert_receive {:assignment, ^replaced, :revoked}
      release(controller, replaced)

      assert Topology.workers(root) == [kept]
      refute_received {:assignment, ^kept, _status}
      refute_received {:watched, @topic, ^controller, _opts, _answer}
    end

    test "keeps its session when the worker of a revoked segment reports it gone" do
      broker = fake_broker()
      {root, controller} = start_stream_consumer(broker)
      assert_receive {:watched, @topic, ^controller, _opts, _answer}
      push_assignment(controller, broker, @subscription_session, 0, [assigned_segment(0)])
      [worker] = Topology.workers(root)
      push_assignment(controller, broker, @subscription_session, 1, [])
      assert_receive {:assignment, ^worker, :revoked}

      send(controller, {:segment_gone, worker})
      :sys.get_state(controller)
      refute_received {:watched, @topic, ^controller, _opts, _answer}
    end

    test "keeps a worker that completed stopped, until its segment is assigned in a new mode" do
      broker = fake_broker()
      {root, controller} = start_stream_consumer(broker)
      push_assignment(controller, broker, @subscription_session, 0, [assigned_segment(0)])
      [{_key, {child, supervisor}}] = Enum.to_list(Root.stream_segments(root))
      [worker] = Topology.workers(root)

      GenServer.stop(worker)
      assert Topology.partition_worker(supervisor) == :undefined

      push_assignment(controller, broker, @subscription_session, 1, [assigned_segment(0)])
      assert [{_key, {^child, ^supervisor}}] = Enum.to_list(Root.stream_segments(root))
      assert Topology.workers(root) == []

      push_assignment(controller, broker, @subscription_session, 2, [assigned_segment(0, @key_shared_buckets)])
      assert %{0 => %{bucket_ranges: @key_shared_buckets}} = segment_opts(root)
    end

    test "replaces a released worker in the segment's new mode" do
      broker = fake_broker()
      {root, controller} = start_stream_consumer(broker)
      push_assignment(controller, broker, @subscription_session, 0, [assigned_segment(0)])
      [worker] = Topology.workers(root)

      push_assignment(controller, broker, @subscription_session, 1, [assigned_segment(0, @key_shared_buckets)])
      assert_receive {:assignment, ^worker, :revoked}
      assert GenServer.call(controller, :status) == :initializing

      release(controller, worker)

      assert :ok = Topology.await_ready(root, 1_000)
      assert %{0 => %{subscription_type: :key_shared, bucket_ranges: @key_shared_buckets}} = segment_opts(root)
    end

    test "replaces a worker that released its segment while its controller restarted" do
      broker = fake_broker()
      {root, controller} = start_stream_consumer(broker)
      push_assignment(controller, broker, @subscription_session, 0, [assigned_segment(0)])
      [worker] = Topology.workers(root)
      push_assignment(controller, broker, @subscription_session, 1, [assigned_segment(0, @key_shared_buckets)])
      assert_receive {:assignment, ^worker, :revoked}

      controller_ref = Process.monitor(controller)
      Process.exit(controller, :kill)
      assert_receive {:DOWN, ^controller_ref, :process, ^controller, :killed}
      send(worker, :release)
      :sys.get_state(worker)

      assert_receive {:watched, @topic, restarted_controller, _opts, {:ok, ^broker, 1}}
                     when restarted_controller != controller

      push_layout(restarted_controller, broker, 1, 0, [])
      worker_ref = Process.monitor(worker)
      push_assignment(restarted_controller, broker, @subscription_session, 1, [assigned_segment(0)])
      assert_receive {:DOWN, ^worker_ref, :process, ^worker, :shutdown}

      assert :ok = Topology.await_ready(root, 1_000)
      assert %{0 => %{bucket_ranges: []}} = segment_opts(root)
      refute Topology.workers(root) == [worker]
    end

    test "reports each assignment it applies, and each segment it removes, as a reconciliation" do
      listen_to_reconciliations()
      broker = fake_broker()
      {root, controller} = start_stream_consumer(broker)

      push_assignment(controller, broker, @subscription_session, 0, [assigned_segment(0)])
      assert_receive {:reconciled, ^controller, %{epoch: 0, desired_segment_count: 1, added_segments: [0]}}
      [worker] = Topology.workers(root)

      push_assignment(controller, broker, @subscription_session, 1, [assigned_segment(0, @key_shared_buckets)])
      assert_receive {:reconciled, ^controller, %{epoch: 1, added_segments: [], removed_segments: []}}
      refute_received {:reconciled, ^controller, _metadata}

      release(controller, worker)
      assert_received {:reconciled, ^controller, %{added_segments: [], removed_segments: [0]}}
      assert_received {:reconciled, ^controller, %{epoch: 1, added_segments: [0], removed_segments: []}}
    end

    test "tells a restarted worker the status of its segment, so that a revoked one is never attached again" do
      broker = fake_broker()
      {root, controller} = start_stream_consumer(broker)
      push_assignment(controller, broker, @subscription_session, 0, [assigned_segment(0)])
      [worker] = Topology.workers(root)
      assert_receive {:assignment, ^worker, :assigned}

      Process.exit(worker, :kill)
      assert_receive {:assignment, restarted_worker, :assigned} when restarted_worker != worker

      push_assignment(controller, broker, @subscription_session, 1, [])
      assert_receive {:assignment, ^restarted_worker, :revoked}
      Process.exit(restarted_worker, :kill)
      assert_receive {:assignment, replacement, :revoked} when replacement not in [worker, restarted_worker]

      release(controller, replacement)
      assert :ok = Topology.await_ready(root, 1_000)
      assert Topology.workers(root) == []
    end

    test "logs and ignores a message it does not expect" do
      {root, controller} =
        start_consumer([{:ok, fake_broker(), 1}], consumer_type: :stream, subscription_name: "orders")

      log =
        capture_log(fn ->
          send(controller, :unexpected)
          :sys.get_state(controller)
        end)

      assert log =~ "received an unexpected message: :unexpected"
      assert Utils.controller(root) == controller
    end
  end

  describe "a producer" do
    test "lets a send with a finite timeout wait for the first layout" do
      broker = fake_broker()
      {root, controller} = start_producer([{:ok, broker, 1}])
      assert Pulsar.Producer.send(root, "payload") == {:error, :not_ready}

      task = Utils.start_waiting(fn -> Pulsar.Producer.send(root, "payload", timeout: 5_000) end)
      push_layout(controller, broker, 1, 0, [segment(0, 0x0000, 0xFFFF)])

      assert Task.await(task) == {:ok, "payload"}
    end

    test "keeps a worker on each active segment, and tells its router the layout" do
      broker = fake_broker()
      {root, controller} = start_producer([{:ok, broker, 1}])

      push_layout(controller, broker, 1, 0, [segment(0, 0x0000, 0x7FFF), segment(1, 0x8000, 0xFFFF)])

      assert :ok = Topology.await_ready(root, 1_000)
      assert routed_ranges(root) == %{{0, 1_000} => {0x0000, 0x7FFF}, {1, 1_000} => {0x8000, 0xFFFF}}

      segment_children =
        for {{:segment, id, created_at}, _pid, _type, _modules} <- Supervisor.which_children(root), do: {id, created_at}

      assert Enum.sort(segment_children) == [{0, 1_000}, {1, 1_000}]
    end

    test "tells its router the partitions of a regular topic, until a migration seals them" do
      partition_0 = "persistent://public/default/orders-partition-0"
      partition_1 = "persistent://public/default/orders-partition-1"
      broker = fake_broker()
      {root, controller} = start_producer([{:ok, broker, 1}], topic: @regular_topic)

      push_layout(controller, broker, 1, 0, [legacy(0, partition_0, :ACTIVE), legacy(1, partition_1, :ACTIVE)])
      assert :ok = Topology.await_ready(root, 1_000)
      assert root |> routed_ranges() |> Map.values() |> Enum.sort() == [{:partition, 0}, {:partition, 1}]

      push_layout(controller, broker, 1, 1, [
        legacy(0, partition_0, :SEALED, created_at: 5_000),
        legacy(1, partition_1, :SEALED, created_at: 5_000),
        segment(2, 0x0000, 0x7FFF),
        segment(3, 0x8000, 0xFFFF)
      ])

      assert routed_ranges(root) == %{{2, 1_000} => {0x0000, 0x7FFF}, {3, 1_000} => {0x8000, 0xFFFF}}
    end

    test "watches again on a layout from before a migration it has applied, though both have epoch 0" do
      broker = fake_broker()
      {root, controller} = start_producer([{:ok, broker, 1}, {:ok, broker, 2}], topic: @regular_topic)
      assert_receive {:watched, @regular_topic, ^controller, _opts, _answer}

      push_layout(controller, broker, 1, 0, [
        legacy(0, @regular_topic, :SEALED, created_at: 5_000),
        segment(1, 0x0000, 0x7FFF),
        segment(2, 0x8000, 0xFFFF)
      ])

      assert routed_ranges(root) == %{{1, 1_000} => {0x0000, 0x7FFF}, {2, 1_000} => {0x8000, 0xFFFF}}

      push_layout(controller, broker, 1, 0, [legacy(0, @regular_topic, :ACTIVE)])

      assert_receive {:watched, @topic, ^controller, _opts, _answer}, 1_000
      assert routed_ranges(root) == %{{1, 1_000} => {0x0000, 0x7FFF}, {2, 1_000} => {0x8000, 0xFFFF}}
    end

    test "gives each segment's worker the entry buckets its layout splits it into" do
      broker = fake_broker()
      {root, controller} = start_producer([{:ok, broker, 1}])
      bucketed = %{segment(0, 0x0000, 0xFFFF) | entry_bucket_splits: [16_384, 32_768, 49_152]}

      push_layout(controller, broker, 1, 0, [bucketed])

      assert segment_ids(root) == [0]
      assert %{0 => %{entry_bucket_splits: [16_384, 32_768, 49_152]}} = segment_opts(root)
    end

    test "removes a sealed segment once its worker has handed back" do
      broker = fake_broker()
      {root, controller} = start_producer([{:ok, broker, 1}])
      push_layout(controller, broker, 1, 0, [segment(0, 0x0000, 0xFFFF)])
      [{0, sealed_worker}] = Topology.partitions(root)

      push_layout(controller, broker, 1, 1, [
        segment(0, 0x0000, 0xFFFF, :SEALED),
        segment(1, 0x0000, 0x7FFF),
        segment(2, 0x8000, 0xFFFF)
      ])

      assert_receive {:sealed, 0, ^sealed_worker}
      await_hand_back(root, controller)

      assert segment_ids(root) == [1, 2]
      assert routed_ranges(root) == %{{1, 1_000} => {0x0000, 0x7FFF}, {2, 1_000} => {0x8000, 0xFFFF}}
      assert :ok = Topology.await_ready(root, 1_000)
    end

    test "hands back a segment dropped while the controller was restarting" do
      broker = fake_broker()
      {root, controller} = start_producer([{:ok, broker, 1}, {:ok, broker, 2}])
      push_layout(controller, broker, 1, 0, [segment(0, 0x0000, 0xFFFF)])
      :ok = Topology.await_ready(root, :producers, timeout: 1_000)
      [{0, worker}] = Topology.partitions(root)

      Process.exit(controller, :kill)
      assert_receive {:watched, @topic, replacement, _opts, {:ok, ^broker, 2}}
      push_layout(replacement, broker, 2, 2, [segment(1, 0x0000, 0x7FFF), segment(2, 0x8000, 0xFFFF)])

      assert_receive {:sealed, 0, ^worker}
      await_hand_back(root, replacement)
      assert segment_ids(root) == [1, 2]
    end

    test "reports each layout it applies, and each segment it removes, as a reconciliation" do
      listen_to_reconciliations()
      broker = fake_broker()
      {_root, controller} = start_producer([{:ok, broker, 1}])

      push_layout(controller, broker, 1, 0, [segment(0, 0x0000, 0xFFFF)])
      assert_receive {:reconciled, ^controller, %{epoch: 0, desired_segment_count: 1, added_segments: [0]}}

      push_layout(controller, broker, 1, 1, [
        segment(0, 0x0000, 0xFFFF, :SEALED),
        segment(1, 0x0000, 0x7FFF),
        segment(2, 0x8000, 0xFFFF)
      ])

      assert_receive {:reconciled, ^controller, %{epoch: 1, desired_segment_count: 2, added_segments: added}}
      assert Enum.sort(added) == [1, 2]
      assert_receive {:reconciled, ^controller, %{removed_segments: [0]}}
    end

    test "logs that it is ready once, not on each layout" do
      topic = "topic://public/default/orders-ready"
      broker = fake_broker()
      {root, controller} = start_producer([{:ok, broker, 1}], topic: topic)

      log = capture_log(fn -> push_layout(controller, broker, 1, 0, [segment(0, 0x0000, 0xFFFF)]) end)

      assert :ok = Topology.await_ready(root, 1_000)
      assert log =~ "Topology for #{topic} is ready: {:ready, :scalable}"
      assert log =~ "Topology reconciliation for #{topic} changed topology: added_segments=[0]"

      log =
        capture_log(fn ->
          push_layout(controller, broker, 1, 1, [
            segment(0, 0x0000, 0xFFFF, :SEALED),
            segment(1, 0x0000, 0x7FFF),
            segment(2, 0x8000, 0xFFFF)
          ])

          assert_receive {:sealed, 0, _worker}
          await_hand_back(root, controller)
        end)

      refute log =~ "Topology for #{topic} is ready"
    end

    test "watches again on an older layout from the same session, and keeps the newer one meanwhile" do
      broker = fake_broker()
      {root, controller} = start_producer([{:ok, broker, 1}, {:ok, broker, 2}])
      split = [segment(0, 0x0000, 0xFFFF, :SEALED), segment(1, 0x0000, 0x7FFF), segment(2, 0x8000, 0xFFFF)]
      push_layout(controller, broker, 1, 1, split)

      push_layout(controller, broker, 1, 0, [segment(0, 0x0000, 0xFFFF)])
      assert_receive {:watched, @topic, ^controller, _opts, {:ok, ^broker, 2}}
      assert routed_ranges(root) == %{{1, 1_000} => {0x0000, 0x7FFF}, {2, 1_000} => {0x8000, 0xFFFF}}

      push_layout(controller, broker, 2, 1, split)
      assert routed_ranges(root) == %{{1, 1_000} => {0x0000, 0x7FFF}, {2, 1_000} => {0x8000, 0xFFFF}}
      assert GenServer.call(controller, :status) == {:ready, :scalable}
    end

    test "follows a topic created again, once it has watched it again" do
      broker = fake_broker()
      {root, controller} = start_producer([{:ok, broker, 1}, {:ok, broker, 2}])

      push_layout(controller, broker, 1, 1, [
        segment(0, 0x0000, 0xFFFF, :SEALED),
        segment(1, 0x0000, 0x7FFF),
        segment(2, 0x8000, 0xFFFF)
      ])

      recreated = [segment(0, 0x0000, 0xFFFF, :ACTIVE, created_at: 2_000)]
      push_layout(controller, broker, 1, 0, recreated)
      assert_receive {:watched, @topic, ^controller, _opts, {:ok, ^broker, 2}}

      push_layout(controller, broker, 2, 0, recreated)
      assert GenServer.call(controller, :status) == {:ready, :scalable}
      assert %{{0, 2_000} => {0x0000, 0xFFFF}} = routed_ranges(root)
    end

    test "tells a restarted router the layout it last applied, without waiting for another" do
      broker = fake_broker()
      {root, controller} = start_producer([{:ok, broker, 1}])
      push_layout(controller, broker, 1, 0, [segment(0, 0x0000, 0xFFFF)])
      router = Topology.router(root)

      ref = Process.monitor(router)
      Process.exit(router, :kill)
      assert_receive {:DOWN, ^ref, :process, ^router, :killed}

      assert :ok = Topology.await_ready(root, :producers, timeout: 2_000)
      refute Topology.router(root) == router
      assert routed_ranges(root) == %{{0, 1_000} => {0x0000, 0xFFFF}}
      assert Pulsar.Producer.send(root, "payload") == {:ok, "payload"}
    end

    test "replaces a segment whose id comes back in a topic created again, once the old one has handed back" do
      old_broker = fake_broker()
      new_broker = fake_broker()
      {root, controller} = start_producer([{:ok, old_broker, 1}, {:ok, new_broker, 2}])
      push_layout(controller, old_broker, 1, 0, [segment(0, 0x0000, 0xFFFF, :ACTIVE, created_at: 1_000)])
      [{0, old_worker}] = Topology.partitions(root)

      capture_log(fn ->
        send(controller, {:scalable_topic_session_lost, old_broker, 1})
        assert_receive {:watched, _topic, ^controller, _opts, {:ok, ^new_broker, 2}}, 1_000
      end)

      push_layout(controller, new_broker, 2, 0, [segment(0, 0x0000, 0xFFFF, :ACTIVE, created_at: 2_000)])

      assert_receive {:sealed, 0, ^old_worker}
      await_hand_back(root, controller)
      assert [{0, new_worker}] = Topology.partitions(root)
      refute new_worker == old_worker
      assert routed_ranges(root) == %{{0, 2_000} => {0x0000, 0xFFFF}}
    end

    test "logs and ignores a message it does not expect" do
      {root, controller} = start_producer([{:ok, fake_broker(), 1}])

      log =
        capture_log(fn ->
          send(controller, :unexpected)
          :sys.get_state(controller)
        end)

      assert log =~ "received an unexpected message: :unexpected"
      assert Utils.controller(root) == controller
    end
  end

  defp fake_broker do
    start_supervised!(Supervisor.child_spec({Task, fn -> Process.sleep(:infinity) end}, id: make_ref()))
  end

  defp fake_watcher(test, answers) do
    {:ok, remaining} = Agent.start_link(fn -> answers end)

    fn topic, controller, opts ->
      answer =
        Agent.get_and_update(remaining, fn
          [last] -> {last, [last]}
          [next | rest] -> {next, rest}
        end)

      send(test, {:watched, topic, controller, opts, answer})
      answer
    end
  end

  defp start_consumer(watch_answers, opts \\ [], controller_opts \\ []) do
    opts = Keyword.merge([consumer_type: :queue], opts)
    start_root(FakeConsumerWorker, :consumers, watch_answers, opts, controller_opts)
  end

  defp start_stream_consumer(broker) do
    subscriber = fn _url, ^broker, _command, :test -> {:ok, broker, @subscription_session} end

    {root, controller} =
      start_consumer([{:ok, broker, 1}], [consumer_type: :stream, subscription_name: "orders"], subscriber: subscriber)

    push_layout(controller, broker, 1, 0, [])
    {root, controller}
  end

  defp start_producer(watch_answers, opts \\ []) do
    opts = Keyword.merge([producer_type: :scalable, send_timeout: 30_000, max_pending_messages: 10], opts)
    start_root(FakeProducerWorker, :producers, watch_answers, opts, [])
  end

  defp start_root(worker, kind, watch_answers, opts, controller_opts) do
    topology_opts =
      Keyword.merge(
        [topic: @topic, name: @name, client: :test, partition_discovery_interval_ms: false, init_args: self()],
        opts
      )

    controller_opts = Keyword.put(controller_opts, :watcher, fake_watcher(self(), watch_answers))

    root =
      start_supervised!(%{
        id: {:root, System.unique_integer([:positive])},
        start: {Root, :start_link, [worker, [], kind, topology_opts, controller_opts]},
        type: :supervisor
      })

    {root, Utils.controller(root)}
  end

  defp start_unsupervised_controller(watch_answers, opts \\ []) do
    opts =
      Keyword.merge(
        [topic: @topic, name: @name, client: :test, consumer_type: :queue, partition_discovery_interval_ms: false],
        opts
      )

    config = %{worker: FakeConsumerWorker, kind: :consumers, opts: opts}

    {:ok, controller} =
      GenServer.start(Controller, {self(), config, [watcher: fake_watcher(self(), watch_answers)]})

    controller
  end

  defp segment(id, first, last, state \\ :ACTIVE, opts \\ []) do
    %Proto.SegmentInfoProto{
      segment_id: id,
      hash_start: first,
      hash_end: last,
      state: state,
      created_at_ms: Keyword.get(opts, :created_at, 1_000)
    }
  end

  defp legacy(id, topic, state, opts \\ []) do
    %{segment(id, 0x0000, 0xFFFF, state, opts) | legacy_topic_name: topic}
  end

  defp assigned_segment(id, bucket_ranges \\ []) do
    %Proto.ScalableAssignedSegment{
      segment_id: id,
      segment_topic: "segment://public/default/orders/0000-ffff-#{id}",
      bucket_ranges: bucket_ranges
    }
  end

  defp push_layout(controller, broker, session_id, epoch, segments) do
    layout = %Proto.CommandScalableTopicUpdate{
      session_id: session_id,
      dag: %Proto.ScalableTopicDAG{epoch: epoch, segments: segments},
      resolved_topic_name: @topic
    }

    send(controller, {:scalable_topic_update, broker, layout})
    :sys.get_state(controller)
  end

  defp push_assignment(controller, broker, session_id, epoch, segments) do
    assignment = %Proto.ScalableConsumerAssignment{layout_epoch: epoch, segments: segments}
    send(controller, {:scalable_assignment, broker, session_id, assignment})
    :sys.get_state(controller)
  end

  defp release(controller, worker) do
    ref = Process.monitor(worker)
    send(worker, :release)
    assert_receive {:DOWN, ^ref, :process, ^worker, :shutdown}
    :sys.get_state(controller)
  end

  defp await_hand_back(root, controller) do
    :sys.get_state(Topology.router(root))
    :sys.get_state(controller)
  end

  defp segment_ids(root) do
    root |> Topology.partitions() |> Enum.map(fn {id, _worker} -> id end) |> Enum.sort()
  end

  defp segment_opts(root) do
    for {id, worker} <- Topology.partitions(root), is_pid(worker), into: %{} do
      {id, worker |> GenServer.call(:opts) |> Map.new()}
    end
  end

  defp routed_ranges(root) do
    %{segments: segments} = root |> Topology.router() |> :sys.get_state()
    Map.new(segments, fn {key, segment} -> {key, segment.range} end)
  end

  defp listen_to_reconciliations do
    id = make_ref()
    :telemetry.attach(id, [:pulsar, :topology, :reconciliation, :stop], &__MODULE__.forward_reconciliation/4, self())
    on_exit(fn -> :telemetry.detach(id) end)
  end

  def forward_reconciliation(_event, _measurements, metadata, test), do: send(test, {:reconciled, self(), metadata})
end
