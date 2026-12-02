defmodule Pulsar.Integration.AccessModesTest do
  use Pulsar.Test.Case, async: true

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

  test "recreating a default fencing producer preserves its broker name and topic epoch", %{
    exclusive_with_fencing_topic: exclusive_with_fencing_topic
  } do
    topic = exclusive_with_fencing_topic <> "-recreated"
    opts = [access_mode: :exclusive_with_fencing, client: @client]

    [{first_name, first_epoch}, {second_name, second_epoch}] =
      for _start <- 1..2 do
        {:ok, producer} = Pulsar.Producer.start(topic, opts)
        assert :ok = Pulsar.Producer.await_ready(producer)

        [worker] = Topology.workers(producer)
        %{producer_name: name, topic_epoch: epoch} = :sys.get_state(worker)

        assert :ok = Pulsar.Producer.stop(producer)
        {name, epoch}
      end

    assert is_integer(first_epoch)
    assert second_name == first_name
    assert second_epoch == first_epoch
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
  test ":exclusive fences a second producer until the first releases the topic", %{
    exclusive_topic: exclusive_topic,
    broker: broker
  } do
    contender = Utils.start_isolated_client(:access_modes_contender, broker)

    assert {:ok, root_1} =
             Pulsar.Producer.start(exclusive_topic, access_mode: :exclusive, client: @client)

    :ok = Pulsar.Producer.await_ready(root_1)
    [worker_1] = Topology.workers(root_1)

    assert {:ok, _} = Pulsar.Producer.send(root_1, "Exclusive message", client: @client)

    assert {:ok, root_2} =
             Pulsar.Producer.start(exclusive_topic,
               access_mode: :exclusive,
               name: "exclusive-2",
               client: contender
             )

    ref = Process.monitor(root_2)

    assert_receive {:telemetry_event,
                    %{
                      event: @opened,
                      metadata: %{success: false, error: :producer_fenced, producer_name: "exclusive-2" <> _}
                    }}

    assert_receive {:DOWN, ^ref, :process, ^root_2, :shutdown}, 10_000

    assert Pulsar.Producer.await_ready(root_2, timeout: 1_000) == {:error, :not_found}
    refute root_2 in Pulsar.Client.producers(contender)

    # Its client keeps starting it over while its own budget lasts, so it is still contending for
    # the topic. Take that client down before releasing it, or which producer wins is a race.
    stop_supervised!(:access_modes_contender)

    ref = Process.monitor(worker_1)
    Pulsar.Producer.stop(root_1)
    assert_receive {:DOWN, ^ref, :process, ^worker_1, _reason}

    assert {:ok, root_2} =
             Pulsar.Producer.start(exclusive_topic,
               access_mode: :exclusive,
               name: "exclusive-3",
               client: @client
             )

    :ok = Pulsar.Producer.await_ready(root_2)

    assert {:ok, _} = Pulsar.Producer.send(root_2, "New exclusive owner", client: @client)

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
    refute worker_2_state.ready

    assert {:ok, _} = Pulsar.Producer.send(root_1, "Message from first producer", client: @client)

    assert {:error, :not_ready} =
             Pulsar.Producer.send(root_2, "Message from second producer while waiting", client: @client)

    ref = Process.monitor(worker_1)
    Pulsar.Producer.stop(root_1)
    assert_receive {:DOWN, ^ref, :process, ^worker_1, _reason}

    :ok = Pulsar.Producer.await_ready(root_2)

    assert {:ok, _} = Pulsar.Producer.send(root_2, "Message from second producer", client: @client)

    Pulsar.Producer.stop(root_2)
  end

  @tag telemetry_listen: [@opened]
  test ":exclusive_with_fencing takes the topic from the producer holding it", %{
    exclusive_with_fencing_topic: exclusive_with_fencing_topic
  } do
    {:ok, root_1} =
      Pulsar.Producer.start(exclusive_with_fencing_topic,
        access_mode: :exclusive,
        name: "original-exclusive",
        client: @client
      )

    :ok = Pulsar.Producer.await_ready(root_1)
    [worker_1] = Topology.workers(root_1)

    # Taken before the fencing below, which is what brings this producer down.
    fenced_ref = Process.monitor(worker_1)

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

    # Both producers are still alive (broker doesn't proactively close fenced producers)
    assert Process.alive?(worker_1)
    assert Process.alive?(worker_2)

    # A send the fenced producer still holds when it registers again is told it was fenced. One
    # made after it has gone finds it down.
    Utils.wait_for(fn ->
      case Pulsar.Producer.send(root_1, "Message from fenced producer", client: @client) do
        {:error, {:ProducerFenced, _message}} -> true
        {:error, {:producer_died, _reason}} -> true
        _other -> false
      end
    end)

    assert_receive {:DOWN, ^fenced_ref, :process, ^worker_1, _reason},
                   5_000,
                   "the fenced producer should have been stopped"

    Utils.wait_for(fn ->
      match?({:ok, _}, Pulsar.Producer.send(root_2, "Probe message", client: @client))
    end)

    # Both opened before either was fenced. A worker keeps the configured name with the sole
    # worker's suffix, so the prefix is what identifies it.
    assert_receive {:telemetry_event,
                    %{event: @opened, metadata: %{success: true, producer_name: "original-exclusive" <> _}}}

    assert_receive {:telemetry_event,
                    %{event: @opened, metadata: %{success: true, producer_name: "fencing-takeover" <> _}}}

    # Fencing is only observed once the broker has reconnected, which is what the wait is for.
    assert_receive {:telemetry_event,
                    %{
                      event: @opened,
                      metadata: %{
                        success: false,
                        error: :producer_fenced,
                        producer_name: "original-exclusive" <> _
                      }
                    }},
                   15_000

    Pulsar.Producer.stop(root_2)
  end
end
