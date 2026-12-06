defmodule Pulsar.Integration.Client.EscalationTest do
  use ExUnit.Case, async: false

  alias Pulsar.Client
  alias Pulsar.Test.Support.DummyConsumer
  alias Pulsar.Test.Support.System
  alias Pulsar.Topology

  @moduletag :integration

  setup_all {Pulsar.Test.Case, :setup_namespace}

  defp host_tree(children) do
    start_supervised!(
      %{
        id: {:host_tree, :erlang.unique_integer([:positive])},
        start: {Supervisor, :start_link, [children, [strategy: :one_for_one]]},
        type: :supervisor
      },
      restart: :temporary
    )
  end

  test "a declared resource is recreated after its client restarts", %{namespace: namespace} do
    topic = System.topic(namespace, "escalation-test-recreated")
    :ok = System.create_topic(topic)
    name = :escalation_recreated
    consumer_name = :declared_recreated

    consumer = [
      topic: topic,
      name: consumer_name,
      subscription_name: "escalation-recreated",
      callback_module: DummyConsumer
    ]

    host = host_tree([{Client, name: name, host: System.broker().service_url, consumers: [consumer]}])
    :ok = Pulsar.Consumer.await_ready(consumer_name, client: name)
    client = Process.whereis(name)
    {:ok, root} = Client.lookup(:consumers, consumer_name, name)
    root_ref = Process.monitor(root)
    client_ref = Process.monitor(client)

    # Not :kill, which leaves the client's named children shutting down while the host restarts it.
    :ok = Supervisor.stop(client, :crash)
    assert_receive {:DOWN, ^client_ref, :process, ^client, :crash}
    assert_receive {:DOWN, ^root_ref, :process, ^root, _reason}
    :ok = Pulsar.Consumer.await_ready(consumer_name, client: name, timeout: 15_000)

    {:ok, replacement} = Client.lookup(:consumers, consumer_name, name)
    assert replacement != root
    assert Process.whereis(name) != client
    assert Process.alive?(host)
  end

  # A worker waiting to start still reads its mailbox, so it is not killed after the timeout.
  test "a consumer still in its startup delay stops promptly", %{namespace: namespace} do
    host_tree([{Client, name: :escalation_delay, host: System.broker().service_url}])

    topic = System.topic(namespace, "escalation-test-delayed")
    :ok = System.create_topic(topic)

    {:ok, consumer} =
      Pulsar.Consumer.start(topic, "escalation-delay", DummyConsumer,
        client: :escalation_delay,
        startup_delay_ms: 30_000
      )

    # The topology-only barrier returns once the worker exists, without waiting for its delayed
    # subscription to become ready.
    :ok = Topology.await_ready(consumer, 10_000)
    [worker] = Topology.workers(consumer)

    ref = Process.monitor(worker)

    started = :erlang.monotonic_time(:millisecond)
    :ok = Pulsar.Consumer.stop(consumer, client: :escalation_delay)
    assert_receive {:DOWN, ^ref, :process, ^worker, _reason}, 15_000
    elapsed = :erlang.monotonic_time(:millisecond) - started

    assert elapsed < 4_000, "took #{elapsed}ms; a worker asleep is killed after the 5000ms timeout"
  end
end
