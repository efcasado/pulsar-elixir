defmodule Pulsar.Integration.Client.ReliabilityTest do
  use Pulsar.Test.Case, async: true

  alias Pulsar.Test.Support.DummyConsumer

  @consumer_callback DummyConsumer

  setup_all %{namespace: namespace} do
    %{topic: System.topic(namespace, "reliability-test-topic")}
  end

  setup_all %{topic: topic} do
    :ok = System.create_topic(topic)
  end

  test "producer registers again when its connection crashes", %{topic: topic} do
    {:ok, root} = Pulsar.Producer.start(topic, producer_options())

    assert_producer_reconnects(root, fn producer ->
      Process.exit(broker(producer), :kill)
    end)
  end

  test "producer registers again after a broker-initiated topic unload", %{namespace: namespace} do
    # NOTE: add support the ExtensibleLoadManager config in the future
    # It adds a reassignment url to skip topic lookup
    # See: https://github.com/apache/pulsar/blob/master/pip/pip-307.md
    topic = System.topic(namespace, "producer-unload-test")

    {:ok, root} = Pulsar.Producer.start(topic, producer_options())

    assert_producer_reconnects(root, fn _producer ->
      :ok = System.unload_topic(topic)
    end)

    Pulsar.Producer.stop(root)
  end

  test "consumer recovers from broker crash", %{topic: topic} do
    {:ok, root} =
      Pulsar.Consumer.start(
        topic,
        "broker-crash",
        @consumer_callback,
        subscription_options()
      )

    assert_worker_restarts(Pulsar.Consumer, root, fn consumer ->
      Process.exit(broker(consumer), :kill)
    end)
  end

  test "consumer recovers from broker-initiated topic unload", %{topic: topic} do
    {:ok, root} =
      Pulsar.Consumer.start(
        topic,
        "topic-unload",
        DummyConsumer,
        subscription_options()
      )

    assert_worker_restarts(Pulsar.Consumer, root, fn _consumer ->
      :ok = System.unload_topic(topic)
    end)
  end

  # A reconnecting broker stays up and exits its workers to make them subscribe again. Trapped,
  # that signal is a message a consumer has to answer rather than outlive. A producer registers
  # again instead, since what it has not had acknowledged exists nowhere else.
  test "Pulsar.Consumer restarts a worker its broker exits to reconnect", %{topic: topic} do
    {:ok, root} = start_resource(topic, Pulsar.Consumer, DummyConsumer, "reconnect-exit")

    assert_worker_restarts(Pulsar.Consumer, root, fn worker ->
      send(worker, {:EXIT, broker(worker), :broker_disconnected})
    end)
  end

  test "Pulsar.Producer keeps a worker its broker exits to reconnect", %{topic: topic} do
    {:ok, root} = start_resource(topic, Pulsar.Producer, nil, "reconnect-exit")

    assert_producer_reconnects(root, fn worker ->
      send(worker, {:EXIT, broker(worker), :broker_disconnected})
    end)
  end

  for {facade, kind, extra_opts} <- [
        {Pulsar.Consumer, :consumers, [subscription_name: "restart-budget", callback_module: DummyConsumer]},
        {Pulsar.Producer, :producers, []}
      ] do
    test "#{inspect(facade)} keeps a four-partition resource and its client through connection loss", %{
      namespace: namespace
    } do
      facade = unquote(facade)
      kind = unquote(kind)
      client = :"#{__MODULE__}.#{kind}"
      topic = System.topic(namespace, "restart-budget-#{kind}")
      :ok = System.create_topic(topic, 4)
      client_pid = start_supervised!({Pulsar.Client, name: client, host: System.broker().service_url})
      branch = Process.whereis(Pulsar.Client.resource_supervisor(kind, client))

      opts = [topic: topic, name: :partitioned, client: client] ++ unquote(extra_opts)

      {:ok, root} = facade.start(opts)
      :ok = facade.await_ready(root)
      workers = Topology.workers(root)
      assert length(workers) == 4
      refs = Map.new(workers, &{Process.monitor(&1), &1})
      connections = workers |> Enum.map(&broker/1) |> Enum.uniq()
      reregistered = watch_reregistrations(kind, workers)

      for connection <- connections, do: Process.exit(connection, :kill)

      assert_recovered(kind, refs, reregistered)
      assert :ok = facade.await_ready(root, timeout: 15_000)
      replacements = Topology.workers(root)
      assert length(replacements) == 4
      assert_replaced(kind, workers, replacements)

      assert Pulsar.Client.lookup(kind, :partitioned, client) == {:ok, root}
      assert Process.whereis(client) == client_pid
      assert Process.whereis(Pulsar.Client.resource_supervisor(kind, client)) == branch
    end
  end

  defp start_resource(topic, Pulsar.Consumer, callback, subscription) do
    Pulsar.Consumer.start(topic, subscription, callback, subscription_options())
  end

  defp start_resource(topic, Pulsar.Producer, _callback, name) do
    Pulsar.Producer.start(topic, Keyword.put(producer_options(), :name, name))
  end

  # A ready worker has already resolved its broker, which is what the restart below needs.
  defp assert_worker_restarts(facade, root, restart) do
    :ok = facade.await_ready(root)
    [before] = Topology.workers(root)

    ref = Process.monitor(before)
    restart.(before)
    assert_receive {:DOWN, ^ref, :process, ^before, _reason}

    :ok = facade.await_ready(root)
    [after_restart] = Topology.workers(root)

    refute Process.alive?(before)
    assert Process.alive?(root)
    assert Process.alive?(after_restart)
    assert before != after_restart
  end

  # A consumer's workers restart and subscribe again. A producer's register again in place, each
  # reporting it once it has.
  defp watch_reregistrations(:consumers, _workers), do: MapSet.new()

  defp watch_reregistrations(:producers, workers) do
    test = self()
    ids = MapSet.new(workers, &:sys.get_state(&1).producer_id)
    handler = {__MODULE__, make_ref()}

    forward = fn _event, _measurements, metadata, _config ->
      if MapSet.member?(ids, metadata.producer_id), do: send(test, {:reregistered, metadata.producer_id})
    end

    :ok = :telemetry.attach(handler, [:pulsar, :producer, :resent], forward, nil)
    on_exit(fn -> :telemetry.detach(handler) end)
    ids
  end

  defp assert_recovered(:consumers, refs, _reregistered) do
    for {ref, worker} <- refs, do: assert_receive({:DOWN, ^ref, :process, ^worker, _reason}, 15_000)
  end

  defp assert_recovered(:producers, _refs, reregistered) do
    for id <- reregistered, do: assert_receive({:reregistered, ^id}, 15_000)
    refute_received {:DOWN, _ref, :process, _worker, _reason}
  end

  defp assert_replaced(:consumers, workers, replacements), do: assert(Enum.all?(replacements, &(&1 not in workers)))
  defp assert_replaced(:producers, workers, replacements), do: assert(Enum.sort(replacements) == Enum.sort(workers))

  # Its worker stays, registers again, and publishes a message sent while it was reconnecting.
  defp assert_producer_reconnects(root, disconnect) do
    :ok = Pulsar.Producer.await_ready(root)
    [worker] = Topology.workers(root)
    ref = Process.monitor(worker)

    disconnect.(worker)
    assert {:ok, %{}} = Pulsar.Producer.send(root, "after-disconnect", timeout: 15_000)
    :ok = Pulsar.Producer.await_ready(root)

    assert Topology.workers(root) == [worker]
    refute_received {:DOWN, ^ref, :process, ^worker, _reason}
  end

  defp broker(worker) do
    %{broker_pid: broker} = :sys.get_state(worker)
    broker
  end

  defp subscription_options do
    [
      client: @client
    ]
  end

  defp producer_options do
    [
      client: @client
    ]
  end
end
