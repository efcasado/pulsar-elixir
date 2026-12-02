defmodule Pulsar.Integration.Consumer.PartitionedTopicTest do
  use Pulsar.Test.Case, async: true

  @consumer_callback Pulsar.Test.Support.DummyConsumer
  @discovery_interval_ms 200
  @reconciliation [:pulsar, :topology, :reconciliation, :stop]
  @messages [
    {"key1", "Message 1 for key1"},
    {"key2", "Message 1 for key2"},
    {"key1", "Message 2 for key1"},
    {"key2", "Message 2 for key2"},
    {"key3", "Message 1 for key3"},
    {"key4", "Message 1 for key4"}
  ]

  setup_all %{namespace: namespace} do
    %{topic: System.topic(namespace, "partition-topic-test")}
  end

  setup_all %{topic: topic} do
    :ok = System.create_topic(topic, 3)
    :ok = System.produce_messages(topic, @messages)

    {:ok, expected_count: length(@messages)}
  end

  test "reads every partition through one worker per partition", %{topic: topic, expected_count: expected_count} do
    {:ok, partitioned_consumer_pid} =
      Pulsar.Consumer.start(
        topic,
        "partitioned-consumers",
        @consumer_callback,
        subscription_options()
      )

    assert Pulsar.Client.consumers(@client) == [partitioned_consumer_pid]

    assert :ok = Pulsar.Consumer.await_ready(partitioned_consumer_pid)
    consumers = Topology.workers(partitioned_consumer_pid)
    assert length(consumers) == 3

    # Every partition worker forwards here, so they are counted off together.
    for _message <- 1..expected_count, do: assert_receive({:consumer, _pid, _message})
    refute_receive {:consumer, _pid, _message}

    :ok = Pulsar.Consumer.stop(partitioned_consumer_pid)
  end

  @tag telemetry_listen: [@reconciliation]
  test "discovers partitions added to the topic", %{namespace: namespace} do
    test_id = :erlang.unique_integer([:positive])
    topic = System.topic(namespace, "partition-discovery-consumer-#{test_id}")

    System.create_topic(topic, 3)

    opts = Keyword.put(subscription_options(), :partition_discovery_interval_ms, @discovery_interval_ms)

    {:ok, partitioned_consumer_pid} =
      Pulsar.Consumer.start(topic, "partition-discovery-#{test_id}", @consumer_callback, opts)

    assert_receive {:telemetry_event, %{event: @reconciliation, metadata: %{topic: ^topic, partition_count: 3}}}

    initial_workers = Topology.workers(partitioned_consumer_pid)

    System.update_partitions(topic, 6)

    # The poller picks the new partitions up and starts a worker for each, leaving the workers
    # already running where they were.
    assert_receive {:telemetry_event,
                    %{
                      event: @reconciliation,
                      metadata: %{topic: ^topic, partition_count: 6, added_partitions: [3, 4, 5]}
                    }},
                   10_000

    assert Enum.all?(initial_workers, &(&1 in Topology.workers(partitioned_consumer_pid)))

    :ok = Pulsar.Consumer.stop(partitioned_consumer_pid)
  end

  test "topic/1 answers for a partitioned consumer and its workers without stopping them", %{topic: topic} do
    {:ok, partitioned} =
      Pulsar.Consumer.start(topic, "topic-at-every-level", @consumer_callback, subscription_options())

    assert :ok = Pulsar.Consumer.await_ready(partitioned)
    assert Pulsar.Consumer.topic(partitioned) == topic

    workers = Topology.workers(partitioned)
    assert length(workers) == 3
    assert Enum.all?(workers, &(Pulsar.Consumer.topic(&1) =~ "#{topic}-partition-"))

    assert Process.alive?(partitioned)
    assert Enum.all?(workers, &Process.alive?/1)

    :ok = Pulsar.Consumer.stop(partitioned)
  end

  test "topic/1 preserves a concrete partition supplied by the caller", %{topic: topic} do
    partition_topic = Pulsar.Topic.partition(topic, 0)

    {:ok, consumer} =
      Pulsar.Consumer.start(
        partition_topic,
        "explicit-partition-topic",
        @consumer_callback,
        subscription_options()
      )

    assert :ok = Pulsar.Consumer.await_ready(consumer)
    assert Pulsar.Consumer.topic(consumer) == partition_topic

    assert [worker] = Topology.workers(consumer)

    assert Pulsar.Consumer.topic(worker) == partition_topic

    :ok = Pulsar.Consumer.stop(consumer)
  end

  test "init/2 tells each worker which partition it resolved to", %{topic: base_topic} do
    {:ok, consumer} =
      Pulsar.Consumer.start(base_topic, "init-context", @consumer_callback, subscription_options())

    assert :ok = Pulsar.Consumer.await_ready(consumer)

    contexts =
      for _worker <- Topology.workers(consumer) do
        assert_receive {:consumer_started, _pid, context}
        context
      end

    assert contexts |> Enum.map(& &1.partition) |> Enum.sort() == [0, 1, 2]

    for context <- contexts do
      assert context.base_topic == base_topic
      assert context.topic == Pulsar.Topic.partition(base_topic, context.partition)
      assert context.subscription_name == "init-context"
      assert context.subscription_type == :shared
      assert String.ends_with?(context.consumer_name, "-partition-#{context.partition}-1")
    end

    :ok = Pulsar.Consumer.stop(consumer)
  end

  test "init/2 reports no partition for a consumer started on a concrete partition topic", %{topic: base_topic} do
    partition_topic = Pulsar.Topic.partition(base_topic, 0)

    {:ok, consumer} =
      Pulsar.Consumer.start(
        partition_topic,
        "init-context-explicit-partition",
        @consumer_callback,
        subscription_options()
      )

    assert :ok = Pulsar.Consumer.await_ready(consumer)

    assert [worker] = Topology.workers(consumer)

    assert_receive {:consumer_started, ^worker, context}

    assert context.partition == nil
    assert context.topic == partition_topic
    assert context.base_topic == partition_topic

    :ok = Pulsar.Consumer.stop(consumer)
  end

  test "send_flow/2 reports an unavailable partition after granting the live ones", %{namespace: namespace} do
    test_id = :erlang.unique_integer([:positive])
    topic = System.topic(namespace, "partial-flow-#{test_id}")
    System.create_topic(topic, 3)

    opts =
      subscription_options()
      |> Keyword.put(:flow_policy, {Pulsar.Test.Support.Flow, :never, []})
      |> Keyword.put(:flow_initial, 0)
      |> Keyword.put(:partition_discovery_interval_ms, false)

    {:ok, consumer} =
      Pulsar.Consumer.start(topic, "partial-flow-#{test_id}", @consumer_callback, opts)

    assert :ok = Pulsar.Consumer.await_ready(consumer)

    workers = Topology.workers(consumer)
    assert length(workers) == 3

    [{partition, _worker} | _rest] = Topology.partitions(consumer)
    :ok = Supervisor.terminate_child(consumer, {:partition, partition})

    live_workers = Topology.workers(consumer)
    assert length(live_workers) == 2
    assert {:error, :no_consumers_available} = Pulsar.Consumer.send_flow(consumer, 1)
    assert Enum.all?(live_workers, &(:sys.get_state(&1).flow_outstanding_permits == 1))

    refute length(workers) == length(live_workers)
    :ok = Pulsar.Consumer.stop(consumer)
  end

  defp subscription_options do
    [
      client: @client,
      initial_position: :earliest,
      flow_initial: 1,
      flow_threshold: 0,
      flow_refill: 1,
      init_args: [forward_to: self()]
    ]
  end
end
