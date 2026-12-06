defmodule Pulsar.Integration.Client.EscalationTest do
  use ExUnit.Case, async: false

  alias Pulsar.Client
  alias Pulsar.Test.Support.DummyConsumer
  alias Pulsar.Test.Support.System
  alias Pulsar.Test.Support.Utils
  alias Pulsar.Topology

  @moduletag :integration

  setup_all {Pulsar.Test.Case, :setup_namespace}

  setup_all %{namespace: namespace} do
    %{missing: System.topic(namespace, "escalation-test-missing")}
  end

  defp host_tree(children, intensity \\ []) do
    start_supervised!(
      %{
        id: {:host_tree, :erlang.unique_integer([:positive])},
        start: {Supervisor, :start_link, [children, [strategy: :one_for_one] ++ intensity]},
        type: :supervisor
      },
      restart: :temporary
    )
  end

  # Every lookup comes from the same worker, still in place afterwards: nothing was restarted.
  defp tree(client, name) do
    {:ok, root} = Client.lookup(:consumers, name, client)
    {Process.whereis(client), root, Utils.controller(root), Topology.partitions(root)}
  end

  test "a declared consumer on a missing topic is asked for again, and restarts nothing", %{
    namespace: namespace,
    missing: missing_topic
  } do
    real_topic = System.topic(namespace, "escalation-test-declared-real")
    :ok = System.create_topic(real_topic)
    Utils.report_lookups(topic: missing_topic)

    consumers = [
      [
        topic: real_topic,
        name: :declared_healthy,
        subscription_name: "escalation-healthy",
        callback_module: DummyConsumer
      ],
      [
        topic: missing_topic,
        name: :declared_missing,
        subscription_name: "escalation-declared",
        callback_module: DummyConsumer,
        force_create_topic: false
      ]
    ]

    host = host_tree([{Client, name: :escalation_declared, host: System.broker().service_url, consumers: consumers}])
    :ok = Pulsar.Consumer.await_ready(:declared_healthy, client: :escalation_declared)
    healthy = tree(:escalation_declared, :declared_healthy)
    worker = Utils.await_lookups()

    assert tree(:escalation_declared, :declared_healthy) == healthy
    assert {_client, _root, _controller, [{_index, ^worker}]} = tree(:escalation_declared, :declared_missing)
    assert Process.alive?(host)
  end

  test "a consumer started at runtime on a missing topic is asked for again, and leaves its siblings", %{
    namespace: namespace,
    missing: missing_topic
  } do
    real_topic = System.topic(namespace, "escalation-test-runtime-real")
    :ok = System.create_topic(real_topic)
    Utils.report_lookups(topic: missing_topic)
    host_tree([{Client, name: :escalation_runtime, host: System.broker().service_url}])

    {:ok, _healthy} =
      Pulsar.Consumer.start(real_topic, "escalation-healthy", DummyConsumer,
        client: :escalation_runtime,
        name: :runtime_healthy
      )

    :ok = Pulsar.Consumer.await_ready(:runtime_healthy, client: :escalation_runtime)
    healthy = tree(:escalation_runtime, :runtime_healthy)

    {:ok, _missing} =
      Pulsar.Consumer.start(missing_topic, "escalation-runtime", DummyConsumer,
        client: :escalation_runtime,
        name: :runtime_missing,
        force_create_topic: false
      )

    worker = Utils.await_lookups()

    assert tree(:escalation_runtime, :runtime_healthy) == healthy
    assert {_client, _root, _controller, [{_index, ^worker}]} = tree(:escalation_runtime, :runtime_missing)
    assert {:error, :timeout} = Pulsar.Consumer.await_ready(:runtime_missing, client: :escalation_runtime, timeout: 100)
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
