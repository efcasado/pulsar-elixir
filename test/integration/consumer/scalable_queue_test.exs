defmodule Pulsar.Integration.Consumer.ScalableQueueTest do
  use Pulsar.Test.Case, async: true

  import ExUnit.CaptureLog

  alias Pulsar.Consumer
  alias Pulsar.Consumer.Options
  alias Pulsar.Consumer.Worker
  alias Pulsar.Test.Support.DummyConsumer
  alias Pulsar.Topology.Controller

  @payloads ~w(msg-1 msg-2 msg-3 msg-4 msg-5 msg-6)

  setup_all %{namespace: namespace} do
    %{topic: System.topic(namespace, "scalable-queue-test", "topic")}
  end

  test "consumes every segment, one worker each", %{topic: base_topic, namespace: namespace} do
    topic = base_topic <> "-segments"
    :ok = System.create_scalable_topic(topic, 2)
    consumer = start_consumer(topic, "segments-sub")

    started = started_segments(2)
    assert started |> Map.keys() |> Enum.sort() == [0, 1]
    assert started[0].topic == System.topic(namespace, "scalable-queue-test-segments/0000-7fff-0", "segment")
    assert started[0].base_topic == topic
    assert consumer |> Topology.workers() |> length() == 2

    publish_keyed(topic, @payloads)
    deliveries = receive_messages(length(@payloads))

    assert deliveries |> Enum.map(& &1.payload) |> Enum.sort() == @payloads
    assert deliveries |> Enum.map(& &1.worker) |> Enum.uniq() |> length() == 2
  end

  test "shares a subscription between separately named queue consumers, each message going to one", %{topic: base_topic} do
    topic = base_topic <> "-shared"
    :ok = System.create_scalable_topic(topic, 2)
    first = start_consumer(topic, "shared-sub", name: :shared_first)
    second = start_consumer(topic, "shared-sub", name: :shared_second)
    started_segments(4)

    workers = MapSet.new(Topology.workers(first) ++ Topology.workers(second))
    assert MapSet.size(workers) == 4

    publish(topic, @payloads)

    deliveries = receive_messages(length(@payloads))
    assert deliveries |> Enum.map(& &1.payload) |> Enum.sort() == @payloads
    assert Enum.all?(deliveries, &MapSet.member?(workers, &1.worker))
    refute_receive {:consumer, _worker, _message}, 1_000
  end

  test "picks up the segments a split creates and keeps the sealed one", %{topic: base_topic} do
    topic = base_topic <> "-split"
    :ok = System.create_scalable_topic(topic)
    consumer = start_consumer(topic, "split-sub")
    %{0 => _segment} = started_segments(1)

    :ok = System.split_scalable_segment(topic, 0)

    assert 2 |> started_segments() |> Map.keys() |> Enum.sort() == [1, 2]
    :ok = Consumer.await_ready(consumer, client: @client)
    assert consumer |> Topology.partitions() |> Enum.map(&elem(&1, 0)) |> Enum.sort() == [0, 1, 2]

    publish_keyed(topic, @payloads)
    deliveries = receive_messages(length(@payloads))
    assert deliveries |> Enum.map(& &1.payload) |> Enum.sort() == @payloads
    assert deliveries |> Enum.map(& &1.segment) |> Enum.uniq() |> Enum.sort() == [1, 2]
  end

  # Both need the broker to create the subscription on the segments a split adds, which the test
  # cluster's Pulsar 5.0.1 does not. A skip, unlike an exclusion, holds under `--only integration`;
  # `--include skip` runs them against a broker that has the fix.
  @split_cursors "needs apache/pulsar#27688, which the test cluster's Pulsar 5.0.1 lacks"

  @tag skip: @split_cursors
  test "reads a split's segments from their start, even at the default :latest position", %{topic: base_topic} do
    topic = base_topic <> "-split-latest"
    :ok = System.create_scalable_topic(topic)
    consumer = start_consumer(topic, "split-latest-sub", initial_position: :latest)
    started_segments(1)

    # Held back from the layout until the split's segments already hold messages, which is what
    # a subscription at :latest would start past.
    controller = controller(consumer)
    :ok = :sys.suspend(controller)
    :ok = System.split_scalable_segment(topic, 0)
    publish(topic, @payloads)
    :ok = :sys.resume(controller)

    assert 2 |> started_segments() |> Map.keys() |> Enum.sort() == [1, 2]
    assert @payloads |> length() |> receive_messages() |> Enum.map(& &1.payload) |> Enum.sort() == @payloads
  end

  @tag skip: @split_cursors
  test "reads the segments a split created while no consumer ran, even at :latest", %{topic: base_topic} do
    topic = base_topic <> "-split-stopped"
    :ok = System.create_scalable_topic(topic)
    consumer = start_consumer(topic, "split-stopped-sub", initial_position: :latest)
    started_segments(1)
    :ok = Consumer.stop(consumer, client: @client)

    :ok = System.split_scalable_segment(topic, 0)
    publish(topic, @payloads)

    start_consumer(topic, "split-stopped-sub", initial_position: :latest)
    assert 3 |> started_segments() |> Map.keys() |> Enum.sort() == [0, 1, 2]
    assert @payloads |> length() |> receive_messages() |> Enum.map(& &1.payload) |> Enum.sort() == @payloads
  end

  test "picks up the segment a merge creates", %{topic: base_topic} do
    topic = base_topic <> "-merge"
    :ok = System.create_scalable_topic(topic, 2)
    start_consumer(topic, "merge-sub")
    started_segments(2)

    :ok = System.merge_scalable_segments(topic, 0, 1)
    assert %{2 => _merged} = started_segments(1)

    publish(topic, @payloads)
    deliveries = receive_messages(length(@payloads))
    assert deliveries |> Enum.map(& &1.payload) |> Enum.sort() == @payloads
    assert deliveries |> Enum.map(& &1.segment) |> Enum.uniq() == [2]
  end

  test "reads what was published before a split from the segment it sealed", %{topic: base_topic} do
    topic = base_topic <> "-backlog"
    :ok = System.create_scalable_topic(topic)
    publish(topic, @payloads)
    :ok = System.split_scalable_segment(topic, 0)

    start_consumer(topic, "backlog-sub")

    deliveries = receive_messages(length(@payloads))
    assert deliveries |> Enum.map(& &1.payload) |> Enum.sort() == @payloads
    assert deliveries |> Enum.map(& &1.segment) |> Enum.uniq() == [0]
  end

  test "does not tell the callback a sealed segment has ended", %{topic: base_topic} do
    topic = base_topic <> "-sealed"
    :ok = System.create_scalable_topic(topic)
    start_consumer(topic, "sealed-sub")
    started_segments(1)

    log =
      capture_log(fn ->
        :ok = System.split_scalable_segment(topic, 0)
        started_segments(2)

        refute_receive {:consumer_end_of_topic, _worker}, 3_000
      end)

    # The broker did report the sealed segment's end; the worker kept it from the callback.
    assert log =~ "drained sealed segment 0 of #{topic}"
  end

  test "does not redeliver what it acknowledged, segment by segment", %{topic: base_topic} do
    topic = base_topic <> "-ack"
    :ok = System.create_scalable_topic(topic, 2)
    consumer = start_consumer(topic, "ack-sub")
    started_segments(2)

    publish_keyed(topic, @payloads)
    assert @payloads |> length() |> receive_messages() |> Enum.map(& &1.segment) |> Enum.uniq() |> Enum.sort() == [0, 1]
    :ok = Consumer.stop(consumer, client: @client)

    start_consumer(topic, "ack-sub")
    started_segments(2)
    publish(topic, ["after-restart"])

    assert [%{payload: "after-restart"}] = receive_messages(1)
    refute_receive {:consumer, _worker, _message}, 1_000
  end

  test "follows the layout again once the connection its session was on is lost", %{topic: base_topic} do
    topic = base_topic <> "-reconnect"
    :ok = System.create_scalable_topic(topic)
    consumer = start_consumer(topic, "reconnect-sub")
    started_segments(1)

    %{session: %{broker: broker}} = consumer |> controller() |> :sys.get_state()
    {_state, %{socket: socket}} = :sys.get_state(broker)
    send(broker, {:tcp_closed, socket})

    # The old session went with the connection, so only a new one can bring the split. The worker
    # of segment 0 may have been on that connection too, and restart.
    :ok = System.split_scalable_segment(topic, 0)

    assert_segments_start([1, 2], 30_000)
  end

  defp assert_segments_start([], _timeout), do: :ok

  defp assert_segments_start(segments, timeout) do
    assert_receive {:consumer_started, _worker, %{segment: segment}}, timeout
    assert_segments_start(List.delete(segments, segment), timeout)
  end

  test "runs a queue consumer declared on a client, and declares it again when its branch restarts", %{topic: base_topic} do
    topic = base_topic <> "-declared"
    :ok = System.create_scalable_topic(topic, 2)
    client = :"#{@client}.Declared"

    declared = [
      topic: topic,
      consumer_type: :queue,
      subscription_name: "declared-sub",
      callback_module: DummyConsumer,
      name: :declared_queue,
      initial_position: :earliest,
      init_args: [forward_to: self()]
    ]

    start_supervised!(
      Supervisor.child_spec(
        {Pulsar.Client, name: client, host: System.broker().service_url, consumers: [declared]},
        id: client
      )
    )

    :ok = Consumer.await_ready(:declared_queue, client: client, timeout: 30_000)
    assert 2 |> started_segments() |> Map.keys() |> Enum.sort() == [0, 1]

    publish(topic, @payloads)
    assert @payloads |> length() |> receive_messages() |> Enum.map(& &1.payload) |> Enum.sort() == @payloads

    # The registry going takes the consumer branch with it, and Bootstrap declares the queue
    # consumer again when the branch comes back.
    {:ok, root} = Pulsar.Client.lookup(:consumers, :declared_queue, client)
    root_ref = Process.monitor(root)
    :consumers |> Pulsar.Client.registry(client) |> Process.whereis() |> Process.exit(:kill)
    assert_receive {:DOWN, ^root_ref, :process, ^root, _reason}, 10_000

    :ok = Consumer.await_ready(:declared_queue, client: client, timeout: 30_000)
    assert {:ok, restored} = Pulsar.Client.lookup(:consumers, :declared_queue, client)
    refute restored == root
    assert 2 |> started_segments() |> Map.keys() |> Enum.sort() == [0, 1]
  end

  # A sealed legacy segment's topic is a persistent:// one, which the broker deletes as it deletes
  # a segment's.
  for {kind, suffix} <- [segment: "-gone", legacy: "-gone-legacy"] do
    test "a #{kind} segment's worker finishes normally once the segment's topic is gone", %{topic: base_topic} do
      topic = base_topic <> unquote(suffix)

      segment_topic =
        case unquote(kind) do
          :segment -> Pulsar.Topic.segment(topic, 0x0000, 0xFFFF, 0)
          :legacy -> Pulsar.Topic.partition(String.replace_prefix(topic, "topic://", "persistent://"), 0)
        end

      opts =
        [
          topic: topic,
          consumer_type: :queue,
          subscription_name: "gone-sub",
          callback_module: DummyConsumer,
          client: @client
        ]
        |> Options.validate!()
        |> Options.to_worker_options()
        |> Keyword.merge(
          topic: segment_topic,
          base_topic: topic,
          partition: nil,
          segment: 0,
          force_create_topic: false,
          name: "gone-segment-0-1",
          connection_slot: 0,
          init_args: [forward_to: self()]
        )

      {:ok, worker} = GenServer.start(Worker, opts)
      ref = Process.monitor(worker)

      assert_receive {:DOWN, ^ref, :process, ^worker, :normal}, 10_000
    end
  end

  # A migration seals each partition as a legacy segment that wraps it, keeping the subscription's
  # cursor there, and adds active segments that take what is published from then on. The consumer
  # starts at :latest, so it reads the backlog only through the cursor the migration kept.
  test "reads a migrated topic through its subscription, the old partitions' backlog included", %{topic: base_topic} do
    topic = base_topic <> "-migrated"
    regular = String.replace_prefix(topic, "topic://", "persistent://")
    :ok = System.create_topic(regular, 2)
    :ok = System.create_subscription(regular, "migrated-sub")
    # The keys spread over both partitions, as over both halves of the hash range.
    publish_keyed(regular, @payloads)

    # Forced: the seeding producer is not V5-managed, and the broker can still count it as attached
    # for a moment after it stops.
    :ok = System.migrate_topic(regular, force: true)
    start_consumer(topic, "migrated-sub", initial_position: :latest)

    started = started_segments(4)
    assert Enum.map(0..1, &started[&1].topic) == [Pulsar.Topic.partition(regular, 0), Pulsar.Topic.partition(regular, 1)]
    assert started[2].topic == String.replace_prefix(topic, "topic://", "segment://") <> "/0000-7fff-2"
    assert started[3].topic == String.replace_prefix(topic, "topic://", "segment://") <> "/8000-ffff-3"

    backlog = receive_messages(length(@payloads))
    assert backlog |> Enum.map(& &1.payload) |> Enum.sort() == @payloads
    assert backlog |> Enum.map(& &1.segment) |> Enum.uniq() |> Enum.sort() == [0, 1]

    publish_keyed(topic, @payloads)
    since = receive_messages(length(@payloads))
    assert since |> Enum.map(& &1.payload) |> Enum.sort() == @payloads
    assert since |> Enum.map(& &1.segment) |> Enum.uniq() |> Enum.sort() == [2, 3]
  end

  test "consumes a partitioned regular topic, one worker per partition", %{topic: base_topic} do
    topic = String.replace_prefix(base_topic, "topic://", "persistent://") <> "-regular"
    :ok = System.create_topic(topic, 2)
    start_consumer(topic, "regular-sub")

    started = started_segments(2)
    assert Enum.map(0..1, &started[&1].topic) == [Pulsar.Topic.partition(topic, 0), Pulsar.Topic.partition(topic, 1)]

    publish_keyed(topic, @payloads)
    deliveries = receive_messages(length(@payloads))
    assert deliveries |> Enum.map(& &1.payload) |> Enum.sort() == @payloads
    assert deliveries |> Enum.map(& &1.segment) |> Enum.uniq() |> Enum.sort() == [0, 1]
  end

  test "consumes a non-partitioned regular topic named without its scheme", %{topic: base_topic} do
    regular = String.replace_prefix(base_topic, "topic://", "persistent://") <> "-short"
    :ok = System.create_topic(regular)
    topic = String.replace_prefix(regular, "persistent://", "")
    start_consumer(topic, "short-sub")

    assert %{0 => %{topic: ^regular, base_topic: ^topic}} = started_segments(1)

    publish(regular, @payloads)
    assert @payloads |> length() |> receive_messages() |> Enum.map(& &1.payload) |> Enum.sort() == @payloads
  end

  test "creates a missing regular topic", %{topic: base_topic} do
    regular = String.replace_prefix(base_topic, "topic://", "persistent://") <> "-missing"
    start_consumer(regular, "missing-sub")
    assert %{0 => %{topic: ^regular}} = started_segments(1)

    publish(regular, @payloads)
    assert @payloads |> length() |> receive_messages() |> Enum.map(& &1.payload) |> Enum.sort() == @payloads
  end

  # The broker answers for a missing regular topic as for an empty non-partitioned one, so it is
  # the worker that finds it missing, as a classic consumer's does.
  test "gives up on a missing regular topic with force_create_topic: false", %{topic: base_topic, broker: broker} do
    regular = String.replace_prefix(base_topic, "topic://", "persistent://") <> "-not-created"
    client = Utils.start_isolated_client(:queue_not_created, broker)

    {:ok, consumer} =
      Consumer.start(regular, "not-created-sub", DummyConsumer,
        consumer_type: :queue,
        client: client,
        force_create_topic: false
      )

    ref = Process.monitor(consumer)
    assert_receive {:DOWN, ^ref, :process, ^consumer, :shutdown}, 5_000
    refute consumer in Pulsar.Client.consumers(client)
  end

  # The Java CLI publishes the backlog: it closes its producer before it exits, so no client that
  # is not V5-managed is attached by the time the migration runs.
  test "keeps consuming a regular topic through its migration, which it does not hold up", %{topic: base_topic} do
    topic = String.replace_prefix(base_topic, "topic://", "persistent://") <> "-migrating"
    :ok = System.create_topic(topic, 2)
    start_consumer(topic, "migrating-sub")
    %{0 => _, 1 => _} = started_segments(2)

    :ok = System.produce_messages(topic, Enum.map(@payloads, &{&1, &1}))
    before = receive_messages(length(@payloads))
    assert before |> Enum.map(& &1.payload) |> Enum.sort() == @payloads

    :ok = System.migrate_topic(topic)
    # The migration seals the legacy segments, whose consumers start again as sealed ones'.
    started = started_segments(4)
    assert started |> Map.keys() |> Enum.sort() == [0, 1, 2, 3]

    scalable = String.replace_prefix(topic, "persistent://", "topic://")
    publish_keyed(scalable, @payloads)
    since = receive_messages(length(@payloads))
    assert since |> Enum.map(& &1.payload) |> Enum.sort() == @payloads
    assert since |> Enum.map(& &1.segment) |> Enum.uniq() |> Enum.sort() == [2, 3]
  end

  test "a classic consumer on a regular topic holds up its migration", %{topic: base_topic} do
    topic = String.replace_prefix(base_topic, "topic://", "persistent://") <> "-held"
    :ok = System.create_topic(topic, 2)
    start_consumer(topic, "held-sub", consumer_type: :classic)

    error = assert_raise RuntimeError, fn -> System.migrate_topic(topic) end
    assert error.message =~ "legacy v4 client connection(s) still attached"
  end

  # The broker pushes no new layout when a regular topic gains partitions: the migration's is the
  # first to wrap them.
  test "consumes a partition added before a migration once the migration wraps it", %{topic: base_topic} do
    topic = String.replace_prefix(base_topic, "topic://", "persistent://") <> "-grown"
    :ok = System.create_topic(topic, 2)
    start_consumer(topic, "grown-sub")
    %{0 => _, 1 => _} = started_segments(2)

    :ok = System.update_partitions(topic, 3)
    :ok = System.migrate_topic(topic)

    started = started_segments(6)
    assert started[2].topic == Pulsar.Topic.partition(topic, 2)
    assert started |> Map.keys() |> Enum.sort() == [0, 1, 2, 3, 4, 5]
  end

  # Without keys, so each goes to whichever active segment the producer picks.
  defp publish(topic, payloads), do: Utils.seed_topic(topic, payloads, client: @client)

  # Each payload its own key, for a test that needs both halves of the hash range to get messages
  # on every run: msg-2 and msg-3 hash into the upper half, the others into the lower.
  defp publish_keyed(topic, payloads), do: Utils.seed_topic(topic, Enum.map(payloads, &{&1, &1}), client: @client)

  defp start_consumer(topic, subscription, opts \\ []) do
    opts =
      Keyword.merge(
        [consumer_type: :queue, client: @client, initial_position: :earliest, init_args: [forward_to: self()]],
        opts
      )

    {:ok, consumer} = Consumer.start(topic, subscription, DummyConsumer, opts)
    :ok = Consumer.await_ready(consumer, client: @client, timeout: 30_000)

    consumer
  end

  defp controller(consumer) do
    [pid] =
      for {{Controller, _kind, _topic, _scheme}, pid, _type, _modules} <- Supervisor.which_children(consumer), do: pid

    pid
  end

  # The contexts of the next `count` workers to start, keyed by their segment.
  defp started_segments(count, timeout \\ 10_000) do
    Map.new(1..count//1, fn _index ->
      assert_receive {:consumer_started, _worker, %{segment: segment} = context}, timeout
      {segment, context}
    end)
  end

  defp receive_messages(count) do
    for _index <- 1..count//1 do
      assert_receive {:consumer, worker, message}, 10_000
      %{payload: message.payload, worker: worker, segment: segment_of(worker)}
    end
  end

  defp segment_of(worker), do: :sys.get_state(worker).segment
end
