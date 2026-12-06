defmodule Pulsar.Integration.Consumer.ScalableQueueTest do
  use Pulsar.Test.Case, async: true

  import ExUnit.CaptureLog

  alias Pulsar.Consumer
  alias Pulsar.Consumer.Options
  alias Pulsar.Consumer.Worker
  alias Pulsar.Test.Support.DummyConsumer

  @payloads ["msg-1", "msg-2", "msg-3", "msg-4", "msg-5", "msg-6"]
  @lower_half_payloads ["msg-1", "msg-4", "msg-5", "msg-6"]
  @upper_half_payloads ["msg-2", "msg-3"]
  @partition_0_payloads ["msg-1", "msg-4", "msg-6"]
  @partition_1_payloads ["msg-2", "msg-3", "msg-5"]
  @receive_timeout 30_000
  @quiet_period 1_000

  describe "a scalable topic" do
    test "consumes each segment with its own worker", %{namespace: namespace} do
      topic = System.topic(namespace, "scalable-queue-segments", "topic")
      # A segment is named after its hash range and its id.
      lower_segment = System.topic(namespace, "scalable-queue-segments/0000-7fff-0", "segment")
      upper_segment = System.topic(namespace, "scalable-queue-segments/8000-ffff-1", "segment")
      :ok = System.create_scalable_topic(topic, 2)

      consumer = start_consumer(topic, "test")
      assert_receive {:consumer_started, lower_worker, %{topic: ^lower_segment, base_topic: ^topic}}, @receive_timeout
      assert_receive {:consumer_started, upper_worker, %{topic: ^upper_segment, base_topic: ^topic}}, @receive_timeout
      assert consumer |> Topology.workers() |> length() == 2

      publish_keyed_by_payload(topic, @payloads)

      assert receive_payloads_by_worker(length(@payloads)) == %{
               lower_worker => @lower_half_payloads,
               upper_worker => @upper_half_payloads
             }
    end

    test "shares a subscription between consumers, delivering each message to one of them", %{namespace: namespace} do
      topic = System.topic(namespace, "scalable-queue-shared", "topic")
      :ok = System.create_scalable_topic(topic, 2)

      first = start_consumer(topic, "shared", name: :first)
      second = start_consumer(topic, "shared", name: :second)
      workers = MapSet.new(Topology.workers(first) ++ Topology.workers(second))
      assert MapSet.size(workers) == 4

      publish_without_keys(topic, @payloads)
      received = receive_payloads_by_worker(length(@payloads))

      assert received |> Map.values() |> List.flatten() |> Enum.sort() == @payloads
      assert Enum.all?(Map.keys(received), &(&1 in workers))
      refute_receive {:consumer, _worker, _message}, @quiet_period
    end

    test "picks up the segments a split creates, and keeps the sealed one", %{namespace: namespace} do
      topic = System.topic(namespace, "scalable-queue-split", "topic")
      lower_segment = System.topic(namespace, "scalable-queue-split/0000-7fff-1", "segment")
      upper_segment = System.topic(namespace, "scalable-queue-split/8000-ffff-2", "segment")
      :ok = System.create_scalable_topic(topic, 1)
      consumer = start_consumer(topic, "test")

      :ok = System.split_scalable_segment(topic, 0)
      assert_receive {:consumer_started, lower_worker, %{topic: ^lower_segment, segment: 1}}, @receive_timeout
      assert_receive {:consumer_started, upper_worker, %{topic: ^upper_segment, segment: 2}}, @receive_timeout

      :ok = Consumer.await_ready(consumer, client: @client)
      segments = consumer |> Topology.partitions() |> Enum.map(fn {segment, _worker} -> segment end)
      assert Enum.sort(segments) == [0, 1, 2]

      publish_keyed_by_payload(topic, @payloads)

      assert receive_payloads_by_worker(length(@payloads)) == %{
               lower_worker => @lower_half_payloads,
               upper_worker => @upper_half_payloads
             }
    end

    @tag skip: "needs apache/pulsar#27688, which the test cluster's Pulsar 5.0.1 lacks"
    test "reads the segments of a split from their start, even at :latest", %{namespace: namespace} do
      topic = System.topic(namespace, "scalable-queue-split-latest", "topic")
      lower_segment = System.topic(namespace, "scalable-queue-split-latest/0000-7fff-1", "segment")
      upper_segment = System.topic(namespace, "scalable-queue-split-latest/8000-ffff-2", "segment")
      :ok = System.create_scalable_topic(topic, 1)
      consumer = start_consumer(topic, "test", initial_position: :latest)

      controller = Utils.controller(consumer)
      :ok = :sys.suspend(controller)
      :ok = System.split_scalable_segment(topic, 0)
      publish_without_keys(topic, @payloads)
      :ok = :sys.resume(controller)
      assert_receive {:consumer_started, _worker, %{topic: ^lower_segment}}, @receive_timeout
      assert_receive {:consumer_started, _worker, %{topic: ^upper_segment}}, @receive_timeout

      received = receive_payloads_by_worker(length(@payloads))
      assert received |> Map.values() |> List.flatten() |> Enum.sort() == @payloads
    end

    @tag skip: "needs apache/pulsar#27688, which the test cluster's Pulsar 5.0.1 lacks"
    test "reads the segments a split created while no consumer ran, even at :latest", %{namespace: namespace} do
      topic = System.topic(namespace, "scalable-queue-split-stopped", "topic")
      sealed_segment = System.topic(namespace, "scalable-queue-split-stopped/0000-ffff-0", "segment")
      lower_segment = System.topic(namespace, "scalable-queue-split-stopped/0000-7fff-1", "segment")
      upper_segment = System.topic(namespace, "scalable-queue-split-stopped/8000-ffff-2", "segment")
      :ok = System.create_scalable_topic(topic, 1)
      consumer = start_consumer(topic, "test", initial_position: :latest)
      assert_receive {:consumer_started, _worker, %{topic: ^sealed_segment}}, @receive_timeout
      :ok = Consumer.stop(consumer, client: @client)

      :ok = System.split_scalable_segment(topic, 0)
      publish_without_keys(topic, @payloads)
      start_consumer(topic, "test", initial_position: :latest)
      assert_receive {:consumer_started, _worker, %{topic: ^sealed_segment}}, @receive_timeout
      assert_receive {:consumer_started, _worker, %{topic: ^lower_segment}}, @receive_timeout
      assert_receive {:consumer_started, _worker, %{topic: ^upper_segment}}, @receive_timeout

      received = receive_payloads_by_worker(length(@payloads))
      assert received |> Map.values() |> List.flatten() |> Enum.sort() == @payloads
    end

    test "picks up the segment a merge creates", %{namespace: namespace} do
      topic = System.topic(namespace, "scalable-queue-merge", "topic")
      merged_segment = System.topic(namespace, "scalable-queue-merge/0000-ffff-2", "segment")
      :ok = System.create_scalable_topic(topic, 2)
      start_consumer(topic, "test")

      :ok = System.merge_scalable_segments(topic, 0, 1)
      assert_receive {:consumer_started, merged_worker, %{topic: ^merged_segment}}, @receive_timeout

      publish_without_keys(topic, @payloads)

      assert receive_payloads_by_worker(length(@payloads)) == %{merged_worker => @payloads}
    end

    test "reads what was published before a split from the sealed segment", %{namespace: namespace} do
      topic = System.topic(namespace, "scalable-queue-backlog", "topic")
      sealed_segment = System.topic(namespace, "scalable-queue-backlog/0000-ffff-0", "segment")
      :ok = System.create_scalable_topic(topic, 1)
      publish_without_keys(topic, @payloads)
      :ok = System.split_scalable_segment(topic, 0)

      start_consumer(topic, "test")
      assert_receive {:consumer_started, sealed_worker, %{topic: ^sealed_segment}}, @receive_timeout

      assert receive_payloads_by_worker(length(@payloads)) == %{sealed_worker => @payloads}
    end

    test "does not tell the callback a sealed segment has ended", %{namespace: namespace} do
      topic = System.topic(namespace, "scalable-queue-sealed", "topic")
      lower_segment = System.topic(namespace, "scalable-queue-sealed/0000-7fff-1", "segment")
      upper_segment = System.topic(namespace, "scalable-queue-sealed/8000-ffff-2", "segment")
      :ok = System.create_scalable_topic(topic, 1)
      start_consumer(topic, "test")

      log =
        capture_log(fn ->
          :ok = System.split_scalable_segment(topic, 0)
          assert_receive {:consumer_started, _worker, %{topic: ^lower_segment}}, @receive_timeout
          assert_receive {:consumer_started, _worker, %{topic: ^upper_segment}}, @receive_timeout
          # Long enough for the broker to report the sealed segment's end, which the worker logs.
          refute_receive {:consumer_end_of_topic, _worker}, 3_000
        end)

      assert log =~ "drained sealed segment 0 of #{topic}"
    end

    test "does not redeliver what it acknowledged", %{namespace: namespace} do
      topic = System.topic(namespace, "scalable-queue-ack", "topic")
      :ok = System.create_scalable_topic(topic, 2)
      consumer = start_consumer(topic, "test")
      publish_keyed_by_payload(topic, @payloads)
      received = receive_payloads_by_worker(length(@payloads))
      assert map_size(received) == 2
      :ok = Consumer.stop(consumer, client: @client)

      start_consumer(topic, "test")
      publish_without_keys(topic, ["after-restart"])

      assert_receive {:consumer, _worker, %{payload: "after-restart"}}, @receive_timeout
      refute_receive {:consumer, _worker, _message}, @quiet_period
    end

    test "follows the layout again once the connection of its session is lost", %{namespace: namespace} do
      topic = System.topic(namespace, "scalable-queue-reconnect", "topic")
      lower_segment = System.topic(namespace, "scalable-queue-reconnect/0000-7fff-1", "segment")
      upper_segment = System.topic(namespace, "scalable-queue-reconnect/8000-ffff-2", "segment")
      :ok = System.create_scalable_topic(topic, 1)
      consumer = start_consumer(topic, "test")

      close_session_connection(consumer)
      :ok = System.split_scalable_segment(topic, 0)

      assert_receive {:consumer_started, _worker, %{topic: ^lower_segment, segment: 1}}, @receive_timeout
      assert_receive {:consumer_started, _worker, %{topic: ^upper_segment, segment: 2}}, @receive_timeout
    end

    test "stops a segment's worker normally once the segment's topic is gone", %{namespace: namespace} do
      topic = System.topic(namespace, "scalable-queue-gone", "topic")
      segment = System.topic(namespace, "scalable-queue-gone/0000-ffff-0", "segment")

      worker = start_segment_worker(topic, segment)
      ref = Process.monitor(worker)

      assert_receive {:DOWN, ^ref, :process, ^worker, :normal}, @receive_timeout
    end

    test "stops a legacy segment's worker normally once the partition is gone", %{namespace: namespace} do
      topic = System.topic(namespace, "scalable-queue-gone-legacy", "topic")
      partition = System.topic(namespace, "scalable-queue-gone-legacy-partition-0")

      worker = start_segment_worker(topic, partition)
      ref = Process.monitor(worker)

      assert_receive {:DOWN, ^ref, :process, ^worker, :normal}, @receive_timeout
    end

    test "runs a queue consumer declared on a client, and declares it again when its branch restarts",
         %{namespace: namespace} do
      topic = System.topic(namespace, "scalable-queue-declared", "topic")
      lower_segment = System.topic(namespace, "scalable-queue-declared/0000-7fff-0", "segment")
      upper_segment = System.topic(namespace, "scalable-queue-declared/8000-ffff-1", "segment")
      :ok = System.create_scalable_topic(topic, 2)
      client = :"#{@client}.Declared"

      declared = [
        topic: topic,
        consumer_type: :queue,
        subscription_name: "test",
        callback_module: DummyConsumer,
        name: :declared,
        initial_position: :earliest,
        init_args: [forward_to: self()]
      ]

      start_supervised!(
        Supervisor.child_spec(
          {Pulsar.Client, name: client, host: System.broker().service_url, consumers: [declared]},
          id: client
        )
      )

      assert_receive {:consumer_started, lower_worker, %{topic: ^lower_segment, segment: 0}}, @receive_timeout
      assert_receive {:consumer_started, upper_worker, %{topic: ^upper_segment, segment: 1}}, @receive_timeout
      :ok = Consumer.await_ready(:declared, client: client, timeout: @receive_timeout)
      publish_keyed_by_payload(topic, @payloads)

      assert receive_payloads_by_worker(length(@payloads)) == %{
               lower_worker => @lower_half_payloads,
               upper_worker => @upper_half_payloads
             }

      {:ok, declared_consumer} = Pulsar.Client.lookup(:consumers, :declared, client)
      ref = Process.monitor(declared_consumer)
      :consumers |> Pulsar.Client.registry(client) |> Process.whereis() |> Process.exit(:kill)
      assert_receive {:DOWN, ^ref, :process, ^declared_consumer, _reason}, @receive_timeout

      assert_receive {:consumer_started, _worker, %{topic: ^lower_segment, segment: 0}}, @receive_timeout
      assert_receive {:consumer_started, _worker, %{topic: ^upper_segment, segment: 1}}, @receive_timeout
      :ok = Consumer.await_ready(:declared, client: client, timeout: @receive_timeout)
      assert {:ok, redeclared_consumer} = Pulsar.Client.lookup(:consumers, :declared, client)
      refute redeclared_consumer == declared_consumer
    end
  end

  describe "a regular topic" do
    test "consumes each partition with its own worker", %{namespace: namespace} do
      topic = System.topic(namespace, "scalable-queue-regular")
      partition_0 = System.topic(namespace, "scalable-queue-regular-partition-0")
      partition_1 = System.topic(namespace, "scalable-queue-regular-partition-1")
      :ok = System.create_topic(topic, 2)

      start_consumer(topic, "test")
      assert_receive {:consumer_started, partition_0_worker, %{topic: ^partition_0}}, @receive_timeout
      assert_receive {:consumer_started, partition_1_worker, %{topic: ^partition_1}}, @receive_timeout

      publish_keyed_by_payload(topic, @payloads)

      assert receive_payloads_by_worker(length(@payloads)) == %{
               partition_0_worker => @partition_0_payloads,
               partition_1_worker => @partition_1_payloads
             }
    end

    test "consumes a non-partitioned topic named without its scheme", %{namespace: namespace} do
      topic = System.topic(namespace, "scalable-queue-short")
      topic_without_scheme = "#{namespace}/scalable-queue-short"
      :ok = System.create_topic(topic)

      start_consumer(topic_without_scheme, "test")
      assert_receive {:consumer_started, worker, %{topic: ^topic, base_topic: ^topic_without_scheme}}, @receive_timeout

      publish_without_keys(topic, @payloads)

      assert receive_payloads_by_worker(length(@payloads)) == %{worker => @payloads}
    end

    test "creates the topic, non-partitioned, when it is missing", %{namespace: namespace} do
      topic = System.topic(namespace, "scalable-queue-missing")

      start_consumer(topic, "test")
      assert_receive {:consumer_started, worker, %{topic: ^topic}}, @receive_timeout

      publish_without_keys(topic, @payloads)

      assert receive_payloads_by_worker(length(@payloads)) == %{worker => @payloads}
    end

    test "keeps asking when the topic is missing and force_create_topic is false", %{
      namespace: namespace,
      broker: broker
    } do
      topic = System.topic(namespace, "scalable-queue-not-created")
      client = Utils.start_isolated_client(:scalable_queue_not_created, broker)
      Utils.report_lookups(client: client)

      {:ok, consumer} =
        Consumer.start(topic, "test", DummyConsumer, consumer_type: :queue, client: client, force_create_topic: false)

      worker = Utils.await_lookups()
      assert Topology.workers(consumer) == [worker]
      assert Consumer.await_ready(consumer, timeout: 100) == {:error, :timeout}
    end

    test "keeps consuming through a migration, without holding it up", %{namespace: namespace} do
      topic = System.topic(namespace, "scalable-queue-migrating")
      partition_0 = System.topic(namespace, "scalable-queue-migrating-partition-0")
      partition_1 = System.topic(namespace, "scalable-queue-migrating-partition-1")
      scalable_topic = System.topic(namespace, "scalable-queue-migrating", "topic")
      lower_segment = System.topic(namespace, "scalable-queue-migrating/0000-7fff-2", "segment")
      upper_segment = System.topic(namespace, "scalable-queue-migrating/8000-ffff-3", "segment")
      :ok = System.create_topic(topic, 2)

      start_consumer(topic, "test")
      assert_receive {:consumer_started, partition_0_worker, %{topic: ^partition_0}}, @receive_timeout
      assert_receive {:consumer_started, partition_1_worker, %{topic: ^partition_1}}, @receive_timeout
      publish_keyed_by_payload(topic, @payloads)

      assert receive_payloads_by_worker(length(@payloads)) == %{
               partition_0_worker => @partition_0_payloads,
               partition_1_worker => @partition_1_payloads
             }

      :ok = System.migrate_topic(topic)
      assert_receive {:consumer_started, _sealed_worker, %{topic: ^partition_0, segment: 0}}, @receive_timeout
      assert_receive {:consumer_started, _sealed_worker, %{topic: ^partition_1, segment: 1}}, @receive_timeout
      assert_receive {:consumer_started, lower_worker, %{topic: ^lower_segment, segment: 2}}, @receive_timeout
      assert_receive {:consumer_started, upper_worker, %{topic: ^upper_segment, segment: 3}}, @receive_timeout
      publish_keyed_by_payload(scalable_topic, @payloads)

      assert receive_payloads_by_worker(length(@payloads)) == %{
               lower_worker => @lower_half_payloads,
               upper_worker => @upper_half_payloads
             }
    end

    test "a classic consumer, unlike a queue consumer, holds up a migration", %{namespace: namespace} do
      topic = System.topic(namespace, "scalable-queue-held")
      :ok = System.create_topic(topic, 2)
      start_consumer(topic, "test", consumer_type: :classic)

      error = assert_raise RuntimeError, fn -> System.migrate_topic(topic) end
      assert error.message =~ "legacy v4 client connection(s) still attached"
    end

    test "starts a worker on every segment a migration wraps, a partition added before it included",
         %{namespace: namespace} do
      topic = System.topic(namespace, "scalable-queue-grown")
      partition_0 = System.topic(namespace, "scalable-queue-grown-partition-0")
      partition_1 = System.topic(namespace, "scalable-queue-grown-partition-1")
      partition_2 = System.topic(namespace, "scalable-queue-grown-partition-2")
      # The migration divides the hash range in three, one segment per partition.
      first_segment = System.topic(namespace, "scalable-queue-grown/0000-5554-3", "segment")
      second_segment = System.topic(namespace, "scalable-queue-grown/5555-aaa9-4", "segment")
      third_segment = System.topic(namespace, "scalable-queue-grown/aaaa-ffff-5", "segment")
      :ok = System.create_topic(topic, 2)
      consumer = start_consumer(topic, "test")
      assert_receive {:consumer_started, _worker, %{topic: ^partition_0}}, @receive_timeout
      assert_receive {:consumer_started, _worker, %{topic: ^partition_1}}, @receive_timeout

      :ok = System.update_partitions(topic, 3)
      :ok = System.migrate_topic(topic)

      assert_receive {:consumer_started, _worker, %{topic: ^partition_0}}, @receive_timeout
      assert_receive {:consumer_started, _worker, %{topic: ^partition_1}}, @receive_timeout
      assert_receive {:consumer_started, _worker, %{topic: ^partition_2}}, @receive_timeout
      assert_receive {:consumer_started, _worker, %{topic: ^first_segment}}, @receive_timeout
      assert_receive {:consumer_started, _worker, %{topic: ^second_segment}}, @receive_timeout
      assert_receive {:consumer_started, _worker, %{topic: ^third_segment}}, @receive_timeout
      :ok = Consumer.await_ready(consumer, client: @client)
      segments = consumer |> Topology.partitions() |> Enum.map(fn {segment, _worker} -> segment end)
      assert Enum.sort(segments) == [0, 1, 2, 3, 4, 5]
    end

    test "reads the backlog through its subscription once the topic is migrated", %{namespace: namespace} do
      topic = System.topic(namespace, "scalable-queue-migrated")
      partition_0 = System.topic(namespace, "scalable-queue-migrated-partition-0")
      partition_1 = System.topic(namespace, "scalable-queue-migrated-partition-1")
      scalable_topic = System.topic(namespace, "scalable-queue-migrated", "topic")
      lower_segment = System.topic(namespace, "scalable-queue-migrated/0000-7fff-2", "segment")
      upper_segment = System.topic(namespace, "scalable-queue-migrated/8000-ffff-3", "segment")
      :ok = System.create_topic(topic, 2)
      :ok = System.create_subscription(topic, "test")
      publish_keyed_by_payload(topic, @payloads)
      :ok = System.migrate_topic(topic)

      start_consumer(scalable_topic, "test", initial_position: :latest)
      assert_receive {:consumer_started, partition_0_worker, %{topic: ^partition_0}}, @receive_timeout
      assert_receive {:consumer_started, partition_1_worker, %{topic: ^partition_1}}, @receive_timeout
      assert_receive {:consumer_started, lower_worker, %{topic: ^lower_segment}}, @receive_timeout
      assert_receive {:consumer_started, upper_worker, %{topic: ^upper_segment}}, @receive_timeout

      assert receive_payloads_by_worker(length(@payloads)) == %{
               partition_0_worker => @partition_0_payloads,
               partition_1_worker => @partition_1_payloads
             }

      publish_keyed_by_payload(scalable_topic, @payloads)

      assert receive_payloads_by_worker(length(@payloads)) == %{
               lower_worker => @lower_half_payloads,
               upper_worker => @upper_half_payloads
             }
    end
  end

  defp publish_without_keys(topic, payloads) do
    Utils.seed_topic(topic, payloads, client: @client, producer_opts: [producer_type: :scalable])
  end

  defp publish_keyed_by_payload(topic, payloads) do
    messages = for payload <- payloads, do: {payload, payload}
    Utils.seed_topic(topic, messages, client: @client, producer_opts: [producer_type: :scalable])
  end

  defp start_consumer(topic, subscription, opts \\ []) do
    {:ok, consumer} =
      Consumer.start(
        topic,
        subscription,
        DummyConsumer,
        Keyword.merge(
          [client: @client, consumer_type: :queue, initial_position: :earliest, init_args: [forward_to: self()]],
          opts
        )
      )

    on_exit(fn -> Consumer.stop(consumer, client: @client) end)
    :ok = Consumer.await_ready(consumer, client: @client, timeout: @receive_timeout)
    consumer
  end

  defp start_segment_worker(topic, segment_topic) do
    opts =
      [topic: topic, consumer_type: :queue, subscription_name: "test", callback_module: DummyConsumer, client: @client]
      |> Options.validate!()
      |> Options.to_worker_options()
      |> Keyword.merge(
        topic: segment_topic,
        base_topic: topic,
        partition: nil,
        segment: 0,
        force_create_topic: false,
        name: "#{segment_topic}-worker",
        connection_slot: 0,
        init_args: [forward_to: self()]
      )

    {:ok, worker} = GenServer.start(Worker, opts)
    worker
  end

  defp close_session_connection(consumer) do
    %{session: %{broker: broker}} = consumer |> Utils.controller() |> :sys.get_state()
    {_state, %{socket: socket}} = :sys.get_state(broker)
    send(broker, {:tcp_closed, socket})
  end

  defp receive_payloads_by_worker(count) do
    received =
      for _message <- 1..count do
        assert_receive {:consumer, worker, message}, @receive_timeout
        {worker, message.payload}
      end

    received
    |> Enum.group_by(fn {worker, _payload} -> worker end, fn {_worker, payload} -> payload end)
    |> Map.new(fn {worker, payloads} -> {worker, Enum.sort(payloads)} end)
  end
end
