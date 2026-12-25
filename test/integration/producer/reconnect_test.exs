defmodule Pulsar.Integration.Producer.ReconnectTest do
  use Pulsar.Test.Case, async: true

  alias Pulsar.Test.Support.DummyConsumer

  @subscription "reconnect-read-back"

  setup_all %{namespace: namespace} do
    %{topic: System.topic(namespace, "producer-reconnect-test")}
  end

  test "a producer keeps what it was sending across a topic unload, in order", %{topic: base_topic} do
    topic = base_topic <> "-unload"
    :ok = System.create_topic(topic)
    :ok = System.enable_deduplication(topic)

    # Without a subscription, the broker may delete what was acknowledged as it loads the topic again.
    :ok = System.create_subscription(topic, @subscription)

    {:ok, producer} = Pulsar.Producer.start(topic, client: @client, name: "reconnect-unload")
    :ok = Pulsar.Producer.await_ready(producer)
    [worker] = Topology.workers(producer)
    ref = Process.monitor(worker)

    payloads = Enum.map(1..200, &"message-#{&1}")
    {before, later} = Enum.split(payloads, 100)

    sends = Enum.map(before, &send_async(producer, &1))
    :ok = System.unload_topic(topic)
    sends = sends ++ Enum.map(later, &send_async(producer, &1))

    for send <- sends, do: assert({:ok, _message_id} = Pulsar.Producer.await(send, 30_000))
    refute_received {:DOWN, ^ref, :process, ^worker, _reason}

    assert read_back(topic, length(payloads)) == payloads
  end

  test "a producer sends again what it had not had acknowledged when its connection went down", %{topic: base_topic} do
    topic = base_topic <> "-connection"
    :ok = System.create_topic(topic)
    :ok = System.enable_deduplication(topic)

    {:ok, producer} = Pulsar.Producer.start(topic, client: @client, name: "reconnect-connection")
    :ok = Pulsar.Producer.await_ready(producer)
    [worker] = Topology.workers(producer)
    %{producer_id: producer_id, broker_pid: connection} = :sys.get_state(worker)

    test = self()
    handler = {__MODULE__, make_ref()}

    :ok =
      :telemetry.attach(
        handler,
        [:pulsar, :producer, :resent],
        fn _event, %{count: count}, %{producer_id: id}, _config ->
          if id == producer_id, do: send(test, {:resent, count})
        end,
        nil
      )

    on_exit(fn -> :telemetry.detach(handler) end)

    # The sends reach the worker ahead of the news that its connection is gone, so it takes them on
    # a connection that cannot acknowledge them, and has to send them again.
    :ok = :sys.suspend(worker)
    payloads = Enum.map(1..20, &"before-reconnect-#{&1}")
    sends = Enum.map(payloads, &send_async(producer, &1))
    Process.exit(connection, :kill)
    :ok = :sys.resume(worker)

    for send <- sends, do: assert({:ok, _message_id} = Pulsar.Producer.await(send, 30_000))
    assert_received {:resent, 20}
    assert Topology.workers(producer) == [worker]

    assert read_back(topic, length(payloads)) == payloads
  end

  defp send_async(producer, payload) do
    {:ok, ref} = Pulsar.Producer.send_async(producer, payload)
    ref
  end

  # A consumer started once publishing is over, so the unload above cannot redeliver to it.
  defp read_back(topic, count) do
    {:ok, consumer} =
      Pulsar.Consumer.start(topic, @subscription, DummyConsumer,
        client: @client,
        initial_position: :earliest,
        init_args: [forward_to: self()]
      )

    :ok = Pulsar.Consumer.await_ready(consumer)

    for _message <- 1..count do
      assert_receive {:consumer, _worker, message}, 15_000
      message.payload
    end
  end
end
