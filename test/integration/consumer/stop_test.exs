defmodule Pulsar.Integration.Consumer.StopTest do
  use Pulsar.Test.Case, async: true

  alias Pulsar.Consumer.Worker
  alias Pulsar.Test.Support.DummyConsumer

  @declared_client :consumer_stop_test_declared_client
  setup_all %{namespace: namespace} do
    %{topic: System.topic(namespace, "consumer-stop-test")}
  end

  test "stopping flushes a manual acknowledgement before releasing the subscription", %{topic: base_topic} do
    topic = base_topic <> "-flush"
    subscription = "flush-sub"

    consumer =
      start_consumer(topic, subscription,
        subscription_type: :exclusive,
        ack_flush_interval_ms: 60_000,
        init_args: [forward_to: self(), manual_ack: true]
      )

    {:ok, producer} = Pulsar.Producer.start(topic, client: @client)
    :ok = Pulsar.Producer.await_ready(producer)
    assert {:ok, _} = Pulsar.Producer.send(producer, "first")
    assert_receive {:consumer, worker, %{payload: "first", message_id: id}}
    assert :ok = Pulsar.Consumer.ack(worker, id)
    assert :ok = Pulsar.Consumer.stop(consumer)

    start_consumer(topic, subscription, create_topic?: false, subscription_type: :exclusive)
    assert {:ok, _} = Pulsar.Producer.send(producer, "next")
    assert_receive {:consumer, replacement, message}
    assert replacement != worker
    assert message.payload == "next"
  end

  test "a replacement receives a message whose acknowledgement was buffered at the crash", %{
    topic: base_topic,
    broker: broker
  } do
    client = Utils.start_isolated_client(:consumer_ack_replay, broker)
    topic = base_topic <> "-replay"
    start_consumer(topic, "replay-sub", client: client, ack_flush_interval_ms: 60_000)
    {:ok, producer} = Pulsar.Producer.start(topic, client: client)
    :ok = Pulsar.Producer.await_ready(producer)
    assert {:ok, _} = Pulsar.Producer.send(producer, "replay")
    assert_receive {:consumer, worker, %{message_id: id}}
    assert Worker.ready?(worker, 5_000)
    Process.exit(worker, :kill)
    assert_receive {:consumer, replacement, %{message_id: ^id, payload: "replay"}}, 10_000
    assert replacement != worker
  end

  test "stopping by pid removes the consumer rather than restarting it", %{topic: base_topic} do
    topic = base_topic <> "-pid"
    consumer = start_consumer(topic, "pid-sub")

    # start_consumer/3 already awaited it; this takes the announcement out of the mailbox so
    # the refute below can only see one from a consumer that came back.
    assert_receive {:consumer_started, _pid, _context}

    assert Pulsar.Consumer.stop(consumer, client: @client) == :ok

    refute_receive {:consumer_started, _pid, _context}, 3_000
    assert_removed(consumer, topic, "pid-sub")
    assert Pulsar.Consumer.stop(consumer, client: @client) == {:error, :not_found}
  end

  test "stopping by pid without naming a client removes it just the same", %{topic: base_topic} do
    topic = base_topic <> "-no-client"
    consumer = start_consumer(topic, "no-client-sub")

    assert Pulsar.Consumer.stop(consumer) == :ok

    assert_removed(consumer, topic, "no-client-sub")
  end

  test "stopping by registered name removes it just the same", %{topic: base_topic} do
    topic = base_topic <> "-name"
    consumer = start_consumer(topic, "name-sub")

    assert Pulsar.Consumer.stop(name(topic, "name-sub"), client: @client) == :ok

    assert_removed(consumer, topic, "name-sub")
    assert Pulsar.Consumer.stop(name(topic, "name-sub"), client: @client) == {:error, :not_found}
  end

  test "stopping a partitioned consumer takes every partition with it", %{topic: base_topic} do
    topic = base_topic <> "-partitioned"
    :ok = System.create_topic(topic, 3)
    consumer = start_consumer(topic, "partitioned-sub", create_topic?: false)

    workers = Pulsar.Topology.workers(consumer)
    assert length(workers) == 3

    assert Pulsar.Consumer.stop(consumer, client: @client) == :ok

    for worker <- workers, do: refute(Process.alive?(worker), "a partition worker outlived its consumer")
    assert_removed(consumer, topic, "partitioned-sub")
  end

  test "leaves the other consumers on the same client alone", %{topic: topic} do
    kept = start_consumer(topic <> "-kept", "kept-sub")
    doomed = start_consumer(topic <> "-doomed", "doomed-sub")

    assert Pulsar.Consumer.stop(doomed, client: @client) == :ok

    assert kept in Pulsar.Client.consumers(@client)
    assert lookup(topic <> "-kept", "kept-sub") == {:ok, kept}
    assert Pulsar.Consumer.stop(kept, client: @client) == :ok
  end

  test "releases the subscription on the broker, so an exclusive one can be taken again", %{topic: base_topic} do
    topic = base_topic <> "-exclusive"
    consumer = start_consumer(topic, "exclusive-sub", subscription_type: :exclusive)

    assert Pulsar.Consumer.stop(consumer, client: @client) == :ok

    replacement = start_consumer(topic, "exclusive-sub", create_topic?: false, subscription_type: :exclusive)

    assert Pulsar.Consumer.stop(replacement, client: @client) == :ok
  end

  test "a consumer declared on the client is not brought back either", %{topic: base_topic} do
    topic = base_topic <> "-declared"
    :ok = System.create_topic(topic)
    broker = System.broker()

    {:ok, _client} =
      Pulsar.Client.start_link(
        name: @declared_client,
        host: broker.service_url,
        consumers: [
          [
            topic: topic,
            subscription_name: "declared-sub",
            callback_module: DummyConsumer,
            init_args: [forward_to: self()]
          ]
        ]
      )

    on_exit(fn -> Pulsar.Client.stop(@declared_client) end)

    :ok = Pulsar.Consumer.await_ready(name(topic, "declared-sub"), client: @declared_client)

    # Drains the announcement, so the refute below can only see one from a restart.
    assert_receive {:consumer_started, _pid, _context}

    assert Pulsar.Consumer.stop(name(topic, "declared-sub"), client: @declared_client) == :ok

    refute_receive {:consumer_started, _pid, _context}, 3_000
    assert Pulsar.Client.consumers(@declared_client) == []
  end

  ## Helpers

  defp start_consumer(topic, subscription, opts \\ []) do
    {create_topic?, opts} = Keyword.pop(opts, :create_topic?, true)
    if create_topic?, do: :ok = System.create_topic(topic)

    opts = Keyword.merge([client: @client, init_args: [forward_to: self()]], opts)

    {:ok, consumer} = Pulsar.Consumer.start(topic, subscription, DummyConsumer, opts)
    :ok = Pulsar.Consumer.await_ready(consumer, client: Keyword.fetch!(opts, :client))

    consumer
  end

  defp assert_removed(consumer, topic, subscription) do
    refute Process.alive?(consumer)
    refute consumer in Pulsar.Client.consumers(@client)

    Utils.wait_for(fn -> lookup(topic, subscription) end,
      until: &(&1 == {:error, :not_found}),
      timeout: 2_000,
      description: "#{name(topic, subscription)} to be unregistered"
    )
  end

  defp name(topic, subscription), do: "#{topic}-#{subscription}"

  defp lookup(topic, subscription), do: Pulsar.Client.lookup(:consumers, name(topic, subscription), @client)
end
