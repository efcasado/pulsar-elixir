defmodule Pulsar.Integration.Consumer.SubscriptionTypesTest do
  use Pulsar.Test.Case, async: true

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
    %{topic: System.topic(namespace, "subscription-types-test")}
  end

  setup_all %{topic: topic} do
    Utils.seed_topic(topic, @messages, client: @client)

    {:ok, expected_count: length(@messages)}
  end

  test ":shared hands each consumer a share of the messages", %{topic: topic, expected_count: expected_count} do
    [consumer1, consumer2] = start_consumers(topic, "shared", :shared, 2, &manual_flow_options/1)

    # A permit each per round, so the broker has exactly one message to give each. Left to
    # itself, whichever consumer drained the backlog first would take all of it.
    rounds = div(expected_count, 2)

    for _round <- 1..rounds do
      :ok = Pulsar.Consumer.send_flow(consumer1, 1)
      :ok = Pulsar.Consumer.send_flow(consumer2, 1)

      assert_receive {:consumer, ^consumer1, _message}
      assert_receive {:consumer, ^consumer2, _message}
    end

    refute_receive {:consumer, _pid, _message}
  end

  test ":key_shared gives each consumer a set of keys no other one sees", %{topic: topic, expected_count: expected_count} do
    [consumer1, consumer2] = start_consumers(topic, "key-shared", :key_shared, 2, &manual_flow_options/1)

    # Granted only once both have subscribed, so the broker has split the hash range before it
    # dispatches anything. Earlier, and the first consumer takes keys that later belong to the
    # second.
    :ok = Pulsar.Consumer.send_flow(consumer1, expected_count)
    :ok = Pulsar.Consumer.send_flow(consumer2, expected_count)

    delivered = receive_messages(expected_count)
    messages1 = Map.get(delivered, consumer1, [])
    messages2 = Map.get(delivered, consumer2, [])

    assert length(messages1) + length(messages2) == expected_count

    extract_keys = fn messages ->
      messages
      |> Enum.map(&Pulsar.Message.key(&1))
      |> Enum.filter(&(&1 != nil))
      |> MapSet.new()
    end

    keys1 = extract_keys.(messages1)
    keys2 = extract_keys.(messages2)
    key_overlap = MapSet.intersection(keys1, keys2)
    assert MapSet.size(key_overlap) == 0
  end

  test ":failover promotes the standby after stopping the active named consumer", %{topic: base_topic} do
    topic = "#{base_topic}-failover"
    :ok = System.create_topic(topic, 1)
    {:ok, producer} = Pulsar.Producer.start(topic, client: @client)
    :ok = Pulsar.Producer.await_ready(producer)

    # For partition zero, the first name stays active when the second consumer joins.
    [{active_root, active}, {_standby_root, standby}] =
      for name <- ["failover-1", "failover-2"] do
        start_consumer(topic, "failover", [name: name] ++ subscription_options(:failover))
      end

    assert {:ok, _message_id} = Pulsar.Producer.send(producer, "before promotion")
    assert_receive {:consumer_active, ^active, true}
    assert_receive {:consumer, ^active, %{payload: "before promotion"}}
    refute_receive {:consumer, ^standby, %{payload: "before promotion"}}
    refute_received {:consumer_active, ^standby, true}

    assert :ok = Pulsar.Consumer.stop(active_root)
    assert_receive {:consumer_active, ^standby, true}

    assert {:ok, _message_id} = Pulsar.Producer.send(producer, "after promotion")
    assert_receive {:consumer, ^standby, %{payload: "after promotion"}}
  end

  test ":exclusive delivers everything to the one consumer it admits", %{topic: topic, expected_count: expected_count} do
    {:ok, exclusive} =
      Pulsar.Consumer.start(
        topic,
        "exclusive",
        @consumer_callback,
        subscription_options(:exclusive)
      )

    :ok = Pulsar.Consumer.await_ready(exclusive)
    [consumer] = Topology.workers(exclusive)

    for _message <- 1..expected_count, do: assert_receive({:consumer, ^consumer, _message})
    refute_receive {:consumer, ^consumer, _message}
  end

  test "a second consumer of an exclusive subscription waits for it, asking again", %{topic: topic, broker: broker} do
    subscription = "exclusive-contended"
    contender_client = Utils.start_isolated_client(:exclusive_contender, broker)
    Utils.report_lookups(client: contender_client)

    {:ok, holder} = Pulsar.Consumer.start(topic, subscription, @consumer_callback, subscription_options(:exclusive))
    :ok = Pulsar.Consumer.await_ready(holder, client: @client)

    {:ok, contender} =
      Pulsar.Consumer.start(
        topic,
        subscription,
        @consumer_callback,
        [name: "exclusive-contender"] ++
          Keyword.put(subscription_options(:exclusive), :client, contender_client)
      )

    worker = Utils.await_lookups(contender)

    assert Topology.workers(contender) == [worker]
    assert Pulsar.Consumer.await_ready(contender, client: contender_client, timeout: 100) == {:error, :timeout}

    :ok = Pulsar.Consumer.stop(holder, client: @client)
    :ok = Pulsar.Consumer.await_ready(contender, client: contender_client, timeout: 35_000)
    assert_received {:consumer_started, ^worker, %{subscription_name: ^subscription}}
    refute_received {:consumer_started, ^worker, _context}
    assert Topology.workers(contender) == [worker]
  end

  # Deliveries from the consumers of one subscription arrive interleaved, so they are grouped
  # by the worker that got each one.
  defp receive_messages(count) do
    for_result =
      for _message <- 1..count do
        assert_receive {:consumer, pid, message}
        {pid, message}
      end

    Enum.group_by(for_result, &elem(&1, 0), &elem(&1, 1))
  end

  defp start_consumers(topic, subscription, type, count, options) do
    for index <- 1..count do
      {_root, worker} = start_consumer(topic, subscription, [name: "#{subscription}-#{index}"] ++ options.(type))
      worker
    end
  end

  defp start_consumer(topic, subscription, opts) do
    {:ok, root} = Pulsar.Consumer.start(topic, subscription, @consumer_callback, opts)
    :ok = Pulsar.Consumer.await_ready(root)
    [worker] = Topology.workers(root)
    {root, worker}
  end

  defp subscription_options(type) do
    [
      client: @client,
      subscription_type: type,
      initial_position: :earliest,
      flow_initial: 1,
      flow_threshold: 0,
      flow_refill: 1,
      init_args: [forward_to: self()]
    ]
  end

  # Manual flow control granting nothing on subscribe, so the test can grant permits
  # explicitly once all consumers are subscribed.
  defp manual_flow_options(type) do
    [
      client: @client,
      subscription_type: type,
      initial_position: :earliest,
      flow_policy: {Pulsar.Test.Support.Flow, :never, []},
      flow_initial: 0,
      init_args: [forward_to: self()]
    ]
  end
end
