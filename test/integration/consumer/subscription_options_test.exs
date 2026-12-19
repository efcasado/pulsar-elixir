defmodule Pulsar.Integration.Consumer.SubscriptionOptionsTest do
  use Pulsar.Test.Case, async: true

  alias Pulsar.Consumer.Worker

  @consumer_callback Pulsar.Test.Support.DummyConsumer
  @messages [
    {"key1", "Message 1 for key1"},
    {"key2", "Message 1 for key2"},
    {"key1", "Message 2 for key1"},
    {"key2", "Message 2 for key2"},
    {"key3", "Message 1 for key3"},
    {"key4", "Message 1 for key4"}
  ]

  setup_all %{namespace: namespace} do
    %{topic: System.topic(namespace, "subscription-options-test")}
  end

  setup_all %{topic: topic} do
    {:ok, producer} = Pulsar.Producer.start(topic, client: @client, name: "subscription-options-seed")
    :ok = Pulsar.Producer.await_ready(producer)

    # "consuming from timestamp" seeks to one message's publish time, which can only name that
    # message if no two share a stamp. The producer stamps to the millisecond as it sends, so
    # these go a millisecond apart rather than together.
    for {key, payload} <- @messages do
      Process.sleep(2)
      {:ok, _message_id} = Pulsar.Producer.send(producer, payload, partition_key: key)
    end

    {:ok, expected_count: length(@messages)}
  end

  test ":name names the root and remains the base of its consumer name on the broker", %{namespace: namespace} do
    {:ok, root} =
      Pulsar.Consumer.start(
        System.topic(namespace, "consumer-naming"),
        "naming",
        @consumer_callback,
        client: @client,
        name: "named-consumer",
        init_args: [forward_to: self()]
      )

    on_exit(fn -> Pulsar.Consumer.stop("named-consumer", client: @client) end)

    :ok = Pulsar.Consumer.await_ready(root)
    [worker] = Topology.workers(root)

    assert :sys.get_state(worker).consumer_name == "named-consumer-1"
  end

  test ":latest starts past what the topic already held", %{topic: topic} do
    {:ok, latest_root} =
      Pulsar.Consumer.start(
        topic,
        "latest",
        @consumer_callback,
        subscription_options(:latest)
      )

    :ok = Pulsar.Consumer.await_ready(latest_root)
    [consumer] = Topology.workers(latest_root)

    refute_receive {:consumer, ^consumer, _message}, 1_000
  end

  test ":earliest starts at the beginning of the topic", %{topic: topic, expected_count: expected_count} do
    {:ok, earliest_root} =
      Pulsar.Consumer.start(
        topic,
        "earliest",
        @consumer_callback,
        subscription_options(:earliest)
      )

    :ok = Pulsar.Consumer.await_ready(earliest_root)
    [consumer] = Topology.workers(earliest_root)

    for _message <- 1..expected_count, do: assert_receive({:consumer, ^consumer, _message})
  end

  test ":start_message_id starts at the message it names", %{topic: topic, expected_count: expected_count} do
    {:ok, setup_root} =
      Pulsar.Consumer.start(
        topic,
        "setup-message-id",
        @consumer_callback,
        subscription_options(:earliest)
      )

    :ok = Pulsar.Consumer.await_ready(setup_root)
    [setup_consumer] = Topology.workers(setup_root)

    [_message1, message2 | _] = receive_messages(setup_consumer, expected_count)

    message_id = {message2.raw.command.message_id.ledgerId, message2.raw.command.message_id.entryId}

    {:ok, message_id_root} =
      Pulsar.Consumer.start(
        topic,
        "from-message-id",
        @consumer_callback,
        subscription_options(:earliest, start_message_id: message_id)
      )

    :ok = Pulsar.Consumer.await_ready(message_id_root)
    [message_id_consumer] = Topology.workers(message_id_root)

    [first_received | _] = receive_messages(message_id_consumer, expected_count - 1)
    assert first_received.payload == message2.payload
  end

  test ":start_timestamp starts at the first message published at or after it", %{
    topic: topic,
    expected_count: expected_count
  } do
    {:ok, setup_root} =
      Pulsar.Consumer.start(
        topic,
        "setup-timestamp",
        @consumer_callback,
        subscription_options(:earliest)
      )

    :ok = Pulsar.Consumer.await_ready(setup_root)
    [setup_consumer] = Topology.workers(setup_root)

    [message1, message2 | _] = receive_messages(setup_consumer, expected_count)
    publish_time = publish_time_from_message(message2)

    {:ok, timestamp_root1} =
      Pulsar.Consumer.start(
        topic,
        "from-timestamp-1",
        @consumer_callback,
        subscription_options(:earliest, start_timestamp: publish_time)
      )

    {:ok, timestamp_root2} =
      Pulsar.Consumer.start(
        topic,
        "from-timestamp-2",
        @consumer_callback,
        subscription_options(:earliest, start_timestamp: 0)
      )

    future_timestamp = 32_503_683_600_000

    {:ok, timestamp_root3} =
      Pulsar.Consumer.start(
        topic,
        "from-timestamp-3",
        @consumer_callback,
        subscription_options(:earliest, start_timestamp: future_timestamp)
      )

    :ok = Pulsar.Consumer.await_ready(timestamp_root1)
    [timestamp_consumer1] = Topology.workers(timestamp_root1)

    :ok = Pulsar.Consumer.await_ready(timestamp_root2)
    [timestamp_consumer2] = Topology.workers(timestamp_root2)

    :ok = Pulsar.Consumer.await_ready(timestamp_root3)
    [timestamp_consumer3] = Topology.workers(timestamp_root3)

    assert_receive {:consumer, ^timestamp_consumer1, first_message1}
    assert_receive {:consumer, ^timestamp_consumer2, first_message2}

    assert first_message1.payload == message2.payload
    assert first_message2.payload == message1.payload
    refute_receive {:consumer, ^timestamp_consumer3, _message}
  end

  test ":start_timestamp is sought once, not again by a worker that restarts", %{topic: base_topic, broker: broker} do
    client = Utils.start_isolated_client(:consumer_seek_once, broker)
    topic = base_topic <> "-seek-once"
    {:ok, producer} = Pulsar.Producer.start(topic, client: client, name: "seek-once-producer")
    :ok = Pulsar.Producer.await_ready(producer)
    for payload <- ["m1", "m2"], do: {:ok, _message_id} = Pulsar.Producer.send(producer, payload)

    opts = Keyword.put(subscription_options(:latest, start_timestamp: 0, ack_buffer_size: 1), :client, client)
    {:ok, root} = Pulsar.Consumer.start(topic, "seek-once", @consumer_callback, opts)

    :ok = Pulsar.Consumer.await_ready(root)
    [worker] = Topology.workers(root)

    assert [%{payload: "m1"}, %{payload: "m2"}] = receive_messages(worker, 2)
    # Wait for both immediate ACKs to reach the connection before killing the worker.
    assert Worker.ready?(worker, 5_000)

    ref = Process.monitor(worker)
    Process.exit(worker, :kill)
    assert_receive {:DOWN, ^ref, :process, ^worker, :killed}

    :ok = Pulsar.Consumer.await_ready(root)
    [restarted] = Topology.workers(root)
    {:ok, _message_id} = Pulsar.Producer.send(producer, "m3")

    assert_receive {:consumer, ^restarted, %{payload: payload}}
    assert payload == "m3"

    Pulsar.Consumer.stop(root)
    Pulsar.Producer.stop(producer)
  end

  test "a durable subscription outlives the consumer that took it", %{topic: topic} do
    {:ok, durable_root} =
      Pulsar.Consumer.start(
        topic,
        "durable",
        @consumer_callback,
        subscription_options(:earliest, durable: true)
      )

    :ok = Pulsar.Consumer.await_ready(durable_root)
    [durable_consumer] = Topology.workers(durable_root)

    ref = Process.monitor(durable_consumer)
    :ok = Pulsar.Consumer.stop(durable_root)

    assert_receive {:DOWN, ^ref, :process, ^durable_consumer, _reason}

    {:ok, subscriptions} = System.topic_subscriptions(topic)
    assert "durable" in subscriptions
  end

  test "await_ready/2 waits for the subscription and the callback, and honours its timeout", %{topic: topic} do
    {:ok, consumer} =
      Pulsar.Consumer.start(
        topic,
        "delayed-ready",
        @consumer_callback,
        subscription_options(:earliest, startup_delay_ms: 500)
      )

    assert :ok = Topology.await_ready(consumer, 1_000)
    assert Pulsar.Consumer.await_ready(consumer, timeout: 25) == {:error, :timeout}
    assert :ok = Pulsar.Consumer.await_ready(consumer)
    assert :ok = Pulsar.Consumer.stop(consumer, client: @client)
  end

  test "a non-durable subscription goes with the consumer that took it", %{topic: topic} do
    {:ok, non_durable_root} =
      Pulsar.Consumer.start(
        topic,
        "non-durable",
        @consumer_callback,
        subscription_options(:earliest, durable: false)
      )

    :ok = Pulsar.Consumer.await_ready(non_durable_root)
    [non_durable_consumer] = Topology.workers(non_durable_root)

    ref = Process.monitor(non_durable_consumer)
    :ok = Pulsar.Consumer.stop(non_durable_root)

    assert_receive {:DOWN, ^ref, :process, ^non_durable_consumer, _reason}

    {:ok, subscriptions} = System.topic_subscriptions(topic)
    refute "non-durable" in subscriptions
  end

  test "force_create_topic: false keeps the consumer asking for the topic until it exists", %{
    namespace: namespace,
    broker: broker
  } do
    non_existent_topic = System.topic(namespace, "subscription-options-non-existent")
    no_force_create_client = Utils.start_isolated_client(:no_force_create, broker)
    Utils.report_lookups(client: no_force_create_client)

    {:ok, no_force_create_root} =
      Pulsar.Consumer.start(
        non_existent_topic,
        "no-force-create",
        @consumer_callback,
        Keyword.put(subscription_options(:earliest, force_create_topic: false), :client, no_force_create_client)
      )

    worker = Utils.await_lookups()

    assert Topology.workers(no_force_create_root) == [worker]
    assert Pulsar.Consumer.await_ready(no_force_create_root, timeout: 100) == {:error, :timeout}

    :ok = System.create_topic(non_existent_topic)
    :ok = Pulsar.Consumer.await_ready(no_force_create_root, timeout: 35_000)
    assert Topology.workers(no_force_create_root) == [worker]
  end

  test "read_compacted reads the last message per key, not every message", %{topic: topic, expected_count: expected_count} do
    :ok = System.compact_topic(topic)

    {:ok, compacted_root} =
      Pulsar.Consumer.start(
        topic,
        "compacted-true",
        @consumer_callback,
        subscription_options(:earliest, read_compacted: true)
      )

    :ok = Pulsar.Consumer.await_ready(compacted_root)
    [compacted_consumer] = Topology.workers(compacted_root)

    {:ok, non_compacted_root} =
      Pulsar.Consumer.start(
        topic,
        "compacted-false",
        @consumer_callback,
        subscription_options(:earliest, read_compacted: false)
      )

    :ok = Pulsar.Consumer.await_ready(non_compacted_root)
    [non_compacted_consumer] = Topology.workers(non_compacted_root)

    compacted_messages = receive_messages(compacted_consumer, 4)
    compacted_messages_map = Map.new(compacted_messages, &{Pulsar.Message.key(&1), &1.payload})

    assert compacted_messages_map["key1"] == "Message 2 for key1"
    assert compacted_messages_map["key2"] == "Message 2 for key2"
    assert compacted_messages_map["key3"] == "Message 1 for key3"
    assert compacted_messages_map["key4"] == "Message 1 for key4"

    # Every message, including the ones compaction superseded.
    receive_messages(non_compacted_consumer, expected_count)
  end

  defp receive_messages(consumer, count) do
    for _message <- 1..count do
      assert_receive {:consumer, ^consumer, message}
      message
    end
  end

  defp subscription_options(initial_position, opts \\ []) do
    [
      client: @client,
      subscription_type: :exclusive,
      initial_position: initial_position,
      init_args: [forward_to: self()]
    ] ++ opts
  end

  defp publish_time_from_message(%Pulsar.Message{} = message) do
    Pulsar.Message.publish_time(message)
  end
end
