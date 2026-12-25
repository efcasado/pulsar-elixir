defmodule Pulsar.Integration.AccessModesTest do
  use Pulsar.Test.Case, async: true

  alias Pulsar.Producer.Worker

  @opened [:pulsar, :producer, :opened, :stop]

  setup_all %{namespace: namespace} do
    %{
      shared_topic: System.topic(namespace, "producer-shared-test"),
      exclusive_topic: System.topic(namespace, "producer-exclusive-test"),
      wait_exclusive_topic: System.topic(namespace, "producer-wait-exclusive-test"),
      exclusive_with_fencing_topic: System.topic(namespace, "producer-exclusive-fencing-test")
    }
  end

  setup_all %{
    shared_topic: shared_topic,
    exclusive_topic: exclusive_topic,
    wait_exclusive_topic: wait_exclusive_topic,
    exclusive_with_fencing_topic: exclusive_with_fencing_topic
  } do
    :ok = System.create_topic(shared_topic)
    :ok = System.create_topic(exclusive_topic)
    :ok = System.create_topic(wait_exclusive_topic)
    :ok = System.create_topic(exclusive_with_fencing_topic)
  end

  test ":shared lets several producers publish to one topic at once", %{shared_topic: shared_topic} do
    assert {:ok, root_1} =
             Pulsar.Producer.start(shared_topic, access_mode: :shared, client: @client)

    assert {:ok, root_2} =
             Pulsar.Producer.start(shared_topic,
               access_mode: :shared,
               name: "shared-producer-2",
               client: @client
             )

    :ok = Pulsar.Producer.await_ready(root_1)
    :ok = Pulsar.Producer.await_ready(root_2)

    assert {:ok, _} = Pulsar.Producer.send(root_1, "Message from producer 1")
    assert {:ok, _} = Pulsar.Producer.send(root_2, "Message from producer 2")

    Pulsar.Producer.stop(root_1)
    Pulsar.Producer.stop(root_2)
  end

  test "a default producer started again keeps its broker name and asks for the topic as a new one", %{
    exclusive_topic: exclusive_topic
  } do
    topic = exclusive_topic <> "-started-again"
    opts = [access_mode: :exclusive, client: @client]

    {:ok, producer} = Pulsar.Producer.start(topic, opts)
    :ok = Pulsar.Producer.await_ready(producer)
    [worker] = Topology.workers(producer)
    %{producer_name: name} = :sys.get_state(worker)
    :ok = Pulsar.Producer.stop(producer)

    {:ok, in_between} = Pulsar.Producer.start(topic, Keyword.put(opts, :name, "in-between"))
    :ok = Pulsar.Producer.await_ready(in_between)
    :ok = Pulsar.Producer.stop(in_between)

    {:ok, producer} = Pulsar.Producer.start(topic, opts)
    assert :ok = Pulsar.Producer.await_ready(producer)
    [worker] = Topology.workers(producer)
    assert %{producer_name: ^name} = :sys.get_state(worker)
    assert {:ok, _message_id} = Pulsar.Producer.send(producer, "from the producer started again")

    Pulsar.Producer.stop(producer)
  end

  # As after a send error, which leaves it registered with its connection. The broker answers the
  # same producer id with the producer it still has, and without that producer's epoch.
  test "a fencing producer that registers again under the same producer id keeps its topic epoch", %{
    exclusive_with_fencing_topic: exclusive_with_fencing_topic
  } do
    topic = exclusive_with_fencing_topic <> "-registers-again"
    {:ok, producer} = Pulsar.Producer.start(topic, access_mode: :exclusive_with_fencing, client: @client)
    assert :ok = Pulsar.Producer.await_ready(producer)

    [worker] = Topology.workers(producer)
    %{producer_id: producer_id, topic_epoch: epoch} = :sys.get_state(worker)
    assert is_integer(epoch)

    send(worker, :register_now)
    assert %{producer_id: ^producer_id, topic_epoch: ^epoch} = :sys.get_state(worker)
    assert {:ok, _message_id} = Pulsar.Producer.send(producer, "after registering again")

    Pulsar.Producer.stop(producer)
  end

  @tag telemetry_listen: [@opened]
  test ":exclusive keeps a second producer asking until the first releases the topic", %{
    exclusive_topic: exclusive_topic,
    broker: broker
  } do
    contender = Utils.start_isolated_client(:access_modes_contender, broker)

    assert {:ok, root_1} =
             Pulsar.Producer.start(exclusive_topic, access_mode: :exclusive, client: @client)

    :ok = Pulsar.Producer.await_ready(root_1)
    [worker_1] = Topology.workers(root_1)

    assert {:ok, _} = Pulsar.Producer.send(root_1, "Exclusive message", client: @client)
    Utils.report_lookups(client: contender)

    assert {:ok, root_2} =
             Pulsar.Producer.start(exclusive_topic,
               access_mode: :exclusive,
               name: "exclusive-2",
               client: contender
             )

    assert_receive {:telemetry_event,
                    %{
                      event: @opened,
                      metadata: %{success: false, error: :producer_fenced, producer_name: "exclusive-2" <> _}
                    }}

    worker_2 = Utils.await_lookups()
    assert Topology.workers(root_2) == [worker_2]
    assert Pulsar.Producer.await_ready(root_2, timeout: 100) == {:error, :timeout}

    ref = Process.monitor(worker_1)
    Pulsar.Producer.stop(root_1)
    assert_receive {:DOWN, ^ref, :process, ^worker_1, _reason}

    :ok = Pulsar.Producer.await_ready(root_2, timeout: 35_000)
    assert Topology.workers(root_2) == [worker_2]
    assert {:ok, _} = Pulsar.Producer.send(root_2, "New exclusive owner", client: contender)

    Pulsar.Producer.stop(root_2)
  end

  test ":wait_for_exclusive queues behind the exclusive producer rather than failing", %{
    wait_exclusive_topic: wait_exclusive_topic
  } do
    # See: https://github.com/apache/pulsar/blob/master/pip/pip-68.md

    assert {:ok, root_1} =
             Pulsar.Producer.start(wait_exclusive_topic,
               access_mode: :exclusive,
               name: "producer-1",
               client: @client
             )

    :ok = Pulsar.Producer.await_ready(root_1)
    [worker_1] = Topology.workers(root_1)

    {:ok, root_2} =
      Pulsar.Producer.start(wait_exclusive_topic,
        access_mode: :wait_for_exclusive,
        name: "waiting-producer-2",
        client: @client
      )

    # The topology-only barrier returns once the queued worker exists, without waiting for the
    # exclusive producer to release the topic.
    :ok = Topology.await_ready(root_2, 10_000)
    [worker_2] = Topology.workers(root_2)
    worker_2_state = :sys.get_state(worker_2)

    assert String.starts_with?(worker_2_state.producer_name, "waiting-producer-2")
    assert worker_2_state.phase == :starting

    assert {:ok, _} = Pulsar.Producer.send(root_1, "Message from first producer", client: @client)

    assert {:error, :not_ready} =
             Pulsar.Producer.send(root_2, "Message from second producer while waiting", client: @client)

    waiting = Task.async(fn -> Pulsar.Producer.send(root_2, "Message sent while waiting", timeout: 30_000) end)
    refute Task.yield(waiting, 100)

    ref = Process.monitor(worker_1)
    Pulsar.Producer.stop(root_1)
    assert_receive {:DOWN, ^ref, :process, ^worker_1, _reason}

    assert {:ok, _} = Task.await(waiting, 30_000)
    :ok = Pulsar.Producer.await_ready(root_2)

    assert {:ok, _} = Pulsar.Producer.send(root_2, "Message from second producer", client: @client)

    Pulsar.Producer.stop(root_2)
  end

  @tag telemetry_listen: [@opened]
  test ":wait_for_exclusive queues again after a fencing producer clears the queue", %{
    wait_exclusive_topic: wait_exclusive_topic
  } do
    topic = wait_exclusive_topic <> "-fenced-out"

    {:ok, holder} = Pulsar.Producer.start(topic, access_mode: :exclusive, name: "queue-holder", client: @client)
    :ok = Pulsar.Producer.await_ready(holder)

    {:ok, waiter} =
      Pulsar.Producer.start(topic, access_mode: :wait_for_exclusive, name: "fenced-out-waiter", client: @client)

    assert_receive {:telemetry_event,
                    %{event: @opened, metadata: %{success: true, producer_name: "fenced-out-waiter" <> _}}},
                   10_000

    {:ok, fencing} =
      Pulsar.Producer.start(topic, access_mode: :exclusive_with_fencing, name: "queue-fencer", client: @client)

    :ok = Pulsar.Producer.await_ready(fencing)

    assert_receive {:telemetry_event,
                    %{event: @opened, metadata: %{success: true, producer_name: "fenced-out-waiter" <> _}}},
                   10_000

    Pulsar.Producer.stop(fencing)

    assert :ok = Pulsar.Producer.await_ready(waiter, timeout: 10_000)
    assert {:ok, _} = Pulsar.Producer.send(waiter, "Message after the queue was cleared", client: @client)

    Pulsar.Producer.stop(holder)
    Pulsar.Producer.stop(waiter)
  end

  @tag telemetry_listen: [@opened]
  test ":exclusive_with_fencing takes the topic from the producer holding it", %{
    exclusive_with_fencing_topic: exclusive_with_fencing_topic
  } do
    {:ok, root_1} =
      Pulsar.Producer.start(exclusive_with_fencing_topic,
        access_mode: :exclusive_with_fencing,
        name: "original-fencing",
        client: @client
      )

    :ok = Pulsar.Producer.await_ready(root_1)
    [worker_1] = Topology.workers(root_1)

    assert :sys.get_state(worker_1).topic_epoch == 0
    assert {:ok, _} = Pulsar.Producer.send(root_1, "Message from original producer", client: @client)

    {:ok, root_2} =
      Pulsar.Producer.start(exclusive_with_fencing_topic,
        access_mode: :exclusive_with_fencing,
        name: "fencing-takeover",
        client: @client
      )

    :ok = Pulsar.Producer.await_ready(root_2)
    [worker_2] = Topology.workers(root_2)

    worker_2_state = :sys.get_state(worker_2)
    assert worker_2_state.topic_epoch == 1

    # Being fenced off stops neither process.
    assert Process.alive?(worker_1)
    assert Process.alive?(worker_2)

    # A send the fenced producer still holds when it registers again is told it was fenced, and so
    # is every later one.
    Utils.wait_for(fn ->
      match?(
        {:error, {:ProducerFenced, _message}},
        Pulsar.Producer.send(root_1, "Message from fenced producer", client: @client)
      )
    end)

    assert {:error, {:ProducerFenced, _message}} =
             Pulsar.Producer.send(root_1, "Message after fencing", client: @client)

    # It stops asking: asking again would take the topic from the newer producer in turn. A retry
    # would come within a second at this point.
    Utils.report_lookups(topic: exclusive_with_fencing_topic)
    refute_receive {:lookup, ^worker_1}, 2_000
    assert Topology.workers(root_1) == [worker_1]

    Utils.wait_for(fn ->
      match?({:ok, _}, Pulsar.Producer.send(root_2, "Probe message", client: @client))
    end)

    # Both opened before either was fenced. A worker keeps the configured name with the sole
    # worker's suffix, so the prefix is what identifies it.
    assert_receive {:telemetry_event,
                    %{event: @opened, metadata: %{success: true, producer_name: "original-fencing" <> _}}}

    assert_receive {:telemetry_event,
                    %{event: @opened, metadata: %{success: true, producer_name: "fencing-takeover" <> _}}}

    # Fencing is only observed once the broker has reconnected, which is what the wait is for.
    assert_receive {:telemetry_event,
                    %{
                      event: @opened,
                      metadata: %{
                        success: false,
                        error: :producer_fenced,
                        producer_name: "original-fencing" <> _
                      }
                    }},
                   15_000

    Pulsar.Producer.stop(root_1)
    Pulsar.Producer.stop(root_2)
  end

  test "a producer whose worker restarts after a newer one took the topic leaves it to the newer one", %{
    exclusive_with_fencing_topic: exclusive_with_fencing_topic
  } do
    topic = exclusive_with_fencing_topic <> "-restart-after-takeover"
    opts = [access_mode: :exclusive_with_fencing, client: @client]

    {:ok, original} = Pulsar.Producer.start(topic, Keyword.put(opts, :name, "original"))
    :ok = Pulsar.Producer.await_ready(original)
    {:ok, takeover} = Pulsar.Producer.start(topic, Keyword.put(opts, :name, "takeover"))
    :ok = Pulsar.Producer.await_ready(takeover)

    {_id, partition, :supervisor, _modules} =
      List.keyfind(Supervisor.which_children(original), {:topic, :non_partitioned}, 0)

    :ok = Supervisor.terminate_child(partition, Worker)
    {:ok, _restarted} = Supervisor.restart_child(partition, Worker)

    assert {:error, {:ProducerFenced, _message}} = Pulsar.Producer.send(original, "after restarting")
    assert {:ok, _message_id} = Pulsar.Producer.send(takeover, "from the newer producer")

    Pulsar.Producer.stop(original)
    Pulsar.Producer.stop(takeover)
  end

  test "a fenced-off producer whose worker restarts stays fenced off without asking for the topic", %{
    exclusive_with_fencing_topic: exclusive_with_fencing_topic
  } do
    topic = exclusive_with_fencing_topic <> "-fenced-restart"
    opts = [access_mode: :exclusive_with_fencing, client: @client]

    {:ok, original} = Pulsar.Producer.start(topic, Keyword.put(opts, :name, "original"))
    :ok = Pulsar.Producer.await_ready(original)
    {:ok, takeover} = Pulsar.Producer.start(topic, Keyword.put(opts, :name, "takeover"))
    :ok = Pulsar.Producer.await_ready(takeover)

    # Pulsar 5.0.1 drops the producer it evicts without telling it, so it learns of the fence by
    # sending.
    assert {:error, {:ProducerFenced, _message}} = Pulsar.Producer.send(original, "after the takeover")

    {_id, partition, :supervisor, _modules} =
      List.keyfind(Supervisor.which_children(original), {:topic, :non_partitioned}, 0)

    Utils.report_lookups(topic: topic)
    :ok = Supervisor.terminate_child(partition, Worker)
    {:ok, restarted} = Supervisor.restart_child(partition, Worker)

    assert {:error, {:ProducerFenced, _message}} = Pulsar.Producer.send(original, "after restarting")
    # A worker looks the topic up before it registers, and before it takes the send.
    refute_received {:lookup, ^restarted}
    assert {:ok, _message_id} = Pulsar.Producer.send(takeover, "from the newer producer")

    Pulsar.Producer.stop(original)
    Pulsar.Producer.stop(takeover)
  end
end
