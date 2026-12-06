defmodule Pulsar.Integration.Consumer.DeadLetterPolicyTest do
  use Pulsar.Test.Case, async: true

  alias Pulsar.Protocol.Binary.Pulsar.Proto
  alias Pulsar.Test.Support.DummyConsumer
  alias Pulsar.Topology

  @messages Enum.map(1..3, &"Message #{&1}")
  @diverted [:pulsar, :consumer, :dead_letter, :diverted]
  @receive_timeout 30_000
  @quiet_period 1_000

  setup_all %{namespace: namespace} do
    %{topic: System.topic(namespace, "dlq-test-topic")}
  end

  setup_all %{topic: topic} do
    Utils.seed_topic(topic, @messages, client: @client)

    :ok
  end

  test "the same shared consumer can use its dead letter topic from separate clients", %{
    topic: base_topic,
    broker: broker
  } do
    other = Module.concat(@client, Other)
    start_supervised!({Pulsar.Client, name: other, host: broker.service_url})
    topic = "#{base_topic}-shared"

    producers =
      for client <- [@client, other] do
        {:ok, consumer} =
          Pulsar.Consumer.start(topic, "shared-dlq", DummyConsumer,
            client: client,
            subscription_type: :shared,
            dead_letter_policy: [max_redelivery: 1]
          )

        on_exit(fn -> Pulsar.Consumer.stop(consumer) end)
        assert :ok = Pulsar.Consumer.await_ready(consumer)
        producer = Utils.dead_letter_producer(consumer)
        assert :ok = Pulsar.Producer.await_ready(producer)
        producer
      end

    for producer <- producers do
      assert {:ok, _message_id} = Pulsar.Producer.send(producer, "dead letter")
    end
  end

  test "an invalid message reaches the DLQ carrying its payload and is acknowledged", %{namespace: namespace} do
    topic = System.topic(namespace, "dlq-invalid-topic")
    subscription = "invalid"
    dlq_topic = topic <> "-" <> subscription <> "-DLQ"

    {:ok, consumer_group} =
      Pulsar.Consumer.start(topic, subscription, DummyConsumer,
        client: @client,
        redelivery_interval: 100,
        dead_letter_policy: [max_redelivery: 1, topic: dlq_topic],
        init_args: [forward_to: self()]
      )

    :ok = Pulsar.Consumer.await_ready(consumer_group)
    [consumer] = Topology.workers(consumer_group)

    {:ok, dlq_group} =
      Pulsar.Consumer.start(dlq_topic, "dlq-consumer", DummyConsumer,
        client: @client,
        initial_position: :earliest,
        init_args: [forward_to: self()]
      )

    :ok = Pulsar.Consumer.await_ready(dlq_group)
    [dlq_consumer] = Topology.workers(dlq_group)

    command = %Proto.CommandMessage{
      consumer_id: 1,
      message_id: %Proto.MessageIdData{ledgerId: 1, entryId: 1},
      redelivery_count: 5
    }

    send(consumer, {:broker_message, {:invalid, command, "corrupt-payload", :checksum_mismatch}})

    assert_receive {:consumer, ^dlq_consumer, %{payload: "corrupt-payload"}}

    # The acknowledgement carries a validation error the broker has to accept; had
    # it not, the connection would have gone and taken the consumer with it.
    assert Process.alive?(consumer)
    assert Pulsar.Consumer.topic(consumer) == topic
  end

  test "diverts a message once it has been redelivered :max_redelivery times", %{topic: base_topic} do
    topic = base_topic
    subscription = "failing"
    dlq_topic = topic <> "-" <> subscription <> "-DLQ"
    max_redelivery = 3

    {:ok, consumer_group} =
      Pulsar.Consumer.start(
        topic,
        subscription,
        DummyConsumer,
        init_args: [fail_all: true, forward_to: self()],
        client: @client,
        initial_position: :earliest,
        subscription_type: :shared,
        redelivery_interval: 100,
        dead_letter_policy: [
          max_redelivery: max_redelivery,
          topic: dlq_topic
        ]
      )

    :ok = Pulsar.Consumer.await_ready(consumer_group)
    [failing_consumer] = Topology.workers(consumer_group)

    {:ok, dlq_consumer_group} =
      Pulsar.Consumer.start(
        dlq_topic,
        "dlq-consumer",
        DummyConsumer,
        client: @client,
        subscription_type: :shared,
        initial_position: :earliest,
        init_args: [forward_to: self()]
      )

    :ok = Pulsar.Consumer.await_ready(dlq_consumer_group)
    [dlq_consumer] = Topology.workers(dlq_consumer_group)

    # The delivery that reaches the threshold is diverted rather than delivered, so the callback
    # sees a message on every attempt below it and never on the one that dead letters it.
    for _attempt <- 1..(length(@messages) * max_redelivery) do
      assert_receive {:consumer, ^failing_consumer, _message}
    end

    refute_receive {:consumer, ^failing_consumer, _message}

    dlq_payloads =
      for _message <- @messages do
        assert_receive {:consumer, ^dlq_consumer, message}
        message.payload
      end

    assert Enum.sort(dlq_payloads) == Enum.sort(@messages)
  end

  test "two named consumers on one subscription each publish to the same dead letter topic", %{topic: base_topic} do
    topic = "#{base_topic}-named-consumers"
    subscription = "shared"
    dlq_topic = "#{topic}-#{subscription}-DLQ"

    {:ok, producer} = Pulsar.Producer.start(topic, client: @client)
    :ok = Pulsar.Producer.await_ready(producer)

    {:ok, dlq_root} =
      Pulsar.Consumer.start(dlq_topic, "monitor", DummyConsumer,
        client: @client,
        initial_position: :earliest,
        init_args: [forward_to: self()]
      )

    :ok = Pulsar.Consumer.await_ready(dlq_root)
    [dlq_consumer] = Topology.workers(dlq_root)

    consumers =
      for name <- [:dlq_first, :dlq_second] do
        {:ok, root} =
          Pulsar.Consumer.start(topic, subscription, DummyConsumer,
            client: @client,
            name: name,
            subscription_type: :shared,
            flow_policy: {Pulsar.Test.Support.Flow, :never, []},
            flow_initial: 0,
            redelivery_interval: 100,
            dead_letter_policy: [max_redelivery: 1, topic: dlq_topic],
            init_args: [fail_all: true, forward_to: self()]
          )

        :ok = Pulsar.Consumer.await_ready(root)
        dlq_producer = Utils.dead_letter_producer(root)
        :ok = Pulsar.Producer.await_ready(dlq_producer)
        {name, root}
      end

    # Give one consumer permits for the initial delivery and redelivery. Its sibling stays
    # subscribed with no permits, so each round exercises that consumer's own producer.
    {:ok, instance_id} = Pulsar.Client.instance_id(@client)

    for {name, root} <- consumers do
      payload = Atom.to_string(name)
      [worker] = Topology.workers(root)

      assert :ok = Pulsar.Consumer.send_flow(root, 2)
      assert {:ok, _message_id} = Pulsar.Producer.send(producer, payload)
      assert_receive {:consumer, ^worker, %{payload: ^payload}}, 5_000
      assert_receive {:consumer, ^dlq_consumer, %{payload: ^payload} = message}, 5_000
      assert Pulsar.Message.producer_name(message) == "#{name}-dead-letter-producer-atom-#{instance_id}-1"
    end
  end

  test "redelivers forever, and creates no topic, when no policy is set", %{topic: base_topic, namespace: namespace} do
    topic = base_topic
    subscription = "no-dlq"
    expected_dlq_topic = "#{topic}-#{subscription}-DLQ"

    {:ok, consumer_group} =
      Pulsar.Consumer.start(
        topic,
        subscription,
        DummyConsumer,
        init_args: [fail_all: true, forward_to: self()],
        client: @client,
        initial_position: :earliest,
        subscription_type: :shared,
        redelivery_interval: 100
      )

    :ok = Pulsar.Consumer.await_ready(consumer_group)
    [failing_consumer] = Topology.workers(consumer_group)

    for _attempt <- 1..(length(@messages) * 2) do
      assert_receive {:consumer, ^failing_consumer, _message}
    end

    {:ok, topics} = System.list_topics(namespace)
    refute expected_dlq_topic in topics
  end

  test "names the topic after the subscription when the policy does not", %{topic: base_topic} do
    topic = base_topic
    subscription = "default-name"
    expected_dlq_topic = "#{topic}-#{subscription}-DLQ"

    {:ok, consumer_group} =
      Pulsar.Consumer.start(
        topic,
        subscription,
        DummyConsumer,
        init_args: [fail_all: true, forward_to: self()],
        client: @client,
        initial_position: :earliest,
        subscription_type: :shared,
        redelivery_interval: 100,
        dead_letter_policy: [
          max_redelivery: 2
        ]
      )

    :ok = Pulsar.Consumer.await_ready(consumer_group)
    [failing_consumer] = Topology.workers(consumer_group)

    {:ok, dlq_consumer_group} =
      Pulsar.Consumer.start(
        expected_dlq_topic,
        "dlq-default-monitor",
        DummyConsumer,
        client: @client,
        subscription_type: :shared,
        initial_position: :earliest,
        init_args: [forward_to: self()]
      )

    :ok = Pulsar.Consumer.await_ready(dlq_consumer_group)
    [dlq_consumer] = Topology.workers(dlq_consumer_group)

    for _message <- @messages do
      assert_receive {:consumer, ^dlq_consumer, _message}
    end

    for _attempt <- 1..(length(@messages) * 2) do
      assert_receive {:consumer, ^failing_consumer, _message}
    end

    refute_receive {:consumer, ^failing_consumer, _message}
  end

  test "producer options configure the running dead letter producer", %{topic: base_topic} do
    topic = "#{base_topic}-producer-options"
    subscription = "producer-options"

    {:ok, consumer_group} =
      Pulsar.Consumer.start(topic, subscription, DummyConsumer,
        client: @client,
        redelivery_interval: 100,
        dead_letter_policy: [max_redelivery: 1, producer: [compression: :lz4, batch_enabled: true]],
        init_args: [forward_to: self()]
      )

    :ok = Pulsar.Consumer.await_ready(consumer_group)

    # The dead letter producer is a child of the consumer's own topology, started alongside it.
    dead_letter_root =
      consumer_group
      |> Supervisor.which_children()
      |> Enum.find_value(fn
        {{:dead_letter, _topic}, pid, :supervisor, _modules} when is_pid(pid) -> pid
        _child -> nil
      end)

    assert is_pid(dead_letter_root)

    :ok = Pulsar.Producer.await_ready(dead_letter_root)
    [producer] = Topology.workers(dead_letter_root)

    producer_state = :sys.get_state(producer)

    # Both differ from the schema defaults, :none and false, so a default cannot satisfy them.
    assert producer_state.compression == :lz4
    assert producer_state.batch_enabled
  end

  @tag telemetry_listen: [
         [:pulsar, :consumer, :message, :nacked],
         [:pulsar, :consumer, :redelivery, :requested],
         [:pulsar, :consumer, :dead_letter, :diverted]
       ]
  test "reports rejecting, retrying and parking a message", %{topic: base_topic} do
    topic = "#{base_topic}-telemetry"
    subscription = "telemetry"
    dead_letter_topic = "#{topic}-#{subscription}-DLQ"

    {:ok, group} =
      Pulsar.Consumer.start(topic, subscription, DummyConsumer,
        init_args: [fail_all: true, forward_to: self()],
        client: @client,
        initial_position: :earliest,
        redelivery_interval: 100,
        dead_letter_policy: [max_redelivery: 1]
      )

    :ok = Pulsar.Consumer.await_ready(group)
    [_consumer] = Topology.workers(group)

    {:ok, producer} = Pulsar.Producer.start(topic, client: @client)
    :ok = Pulsar.Producer.await_ready(producer, client: @client)
    {:ok, _id} = Pulsar.Producer.send(producer, "doomed")

    assert_receive {:telemetry_event,
                    %{
                      event: [:pulsar, :consumer, :message, :nacked],
                      measurements: %{count: 1},
                      metadata: %{topic: ^topic, subscription_name: ^subscription}
                    }},
                   5_000

    assert_receive {:telemetry_event,
                    %{
                      event: [:pulsar, :consumer, :redelivery, :requested],
                      measurements: %{count: 1}
                    }},
                   5_000

    assert_receive {:telemetry_event,
                    %{
                      event: [:pulsar, :consumer, :dead_letter, :diverted],
                      measurements: %{count: 1},
                      metadata: %{
                        topic: ^topic,
                        subscription_name: ^subscription,
                        dead_letter_topic: ^dead_letter_topic,
                        redelivery_count: 1
                      }
                    }},
                   5_000
  end

  test "crashes without acknowledging the message when the dead letter producer has gone", %{
    namespace: namespace,
    broker: broker
  } do
    topic = System.topic(namespace, "dlq-producer-gone-topic")
    subscription = "dlq-producer-gone"
    payload = "outlives-the-consumer"
    # Its own client, so the crash loop cannot use up the restarts of the client the others share.
    client = Utils.start_isolated_client(:dlq_producer_gone, broker)

    {:ok, consumer_group} =
      Pulsar.Consumer.start(topic, subscription, DummyConsumer,
        client: client,
        redelivery_interval: 100,
        dead_letter_policy: [max_redelivery: 1],
        init_args: [fail_all: true, forward_to: self()]
      )

    :ok = Pulsar.Consumer.await_ready(consumer_group)
    [consumer] = Topology.workers(consumer_group)

    dead_letter_root = Utils.dead_letter_producer(consumer_group)
    dead_letter_ref = Process.monitor(dead_letter_root)

    # Removed rather than stopped: the companion is :permanent, so an exit would be started over.
    :ok = Topology.stop(dead_letter_root)
    assert_receive {:DOWN, ^dead_letter_ref, :process, ^dead_letter_root, _reason}

    assert Utils.dead_letter_producer(consumer_group) == nil

    consumer_ref = Process.monitor(consumer)

    Utils.seed_topic(topic, [payload], client: @client)

    assert_receive {:DOWN, ^consumer_ref, :process, ^consumer,
                    {{:badmatch, {:error, :no_dead_letter_producer}}, _stacktrace}},
                   15_000

    # It is crashing on a loop by design, so take it down before reading the subscription.
    :ok = Pulsar.Consumer.stop(consumer_group)

    {:ok, replacement} =
      Pulsar.Consumer.start(topic, subscription, DummyConsumer,
        client: @client,
        init_args: [forward_to: self()]
      )

    :ok = Pulsar.Consumer.await_ready(replacement)
    [worker] = Topology.workers(replacement)

    assert_receive {:consumer, ^worker, %Pulsar.Message{payload: ^payload}}, 15_000
  end

  @tag telemetry_listen: [@diverted]
  test "a queue consumer diverts to the scalable dead letter topic named after its subscription, creating it",
       %{namespace: namespace} do
    topic = System.topic(namespace, "dlq-queue", "topic")
    dlq_topic = System.topic(namespace, "dlq-queue-failing-DLQ", "topic")
    :ok = System.create_scalable_topic(topic, 1)
    start_failing_queue_consumer(topic, max_redelivery: 2)
    assert_receive {:consumer_started, failing_worker, %{base_topic: ^topic}}, @receive_timeout

    Utils.seed_topic(topic, [{"customer-1", "keeps failing"}], client: @client)
    assert_receive {:consumer, ^failing_worker, %{payload: "keeps failing"}}, @receive_timeout
    assert_receive {:consumer, ^failing_worker, %{payload: "keeps failing"}}, @receive_timeout

    assert_receive {:telemetry_event, %{event: @diverted, metadata: %{base_topic: ^topic, redelivery_count: 2}}},
                   @receive_timeout

    refute_receive {:consumer, ^failing_worker, _message}, @quiet_period

    start_consumer(dlq_topic, "inspection", consumer_type: :queue, force_create_topic: false)
    assert_receive {:consumer_started, dlq_worker, %{base_topic: ^dlq_topic}}, @receive_timeout
    assert_receive {:consumer, ^dlq_worker, diverted}, @receive_timeout

    assert {diverted.payload, Pulsar.Message.key(diverted)} == {"keeps failing", "customer-1"}
    assert origin(diverted) == %{"REAL_TOPIC" => topic, "REAL_SUBSCRIPTION" => "failing"}
  end

  @tag telemetry_listen: [@diverted]
  test "a queue consumer of a regular topic names the topic it consumes, not a partition, as the origin",
       %{namespace: namespace} do
    topic = System.topic(namespace, "dlq-queue-regular")
    dlq_topic = System.topic(namespace, "dlq-queue-regular-failing-DLQ")
    :ok = System.create_topic(topic, 2)
    start_failing_queue_consumer(topic, max_redelivery: 1)

    Utils.seed_topic(topic, ["keeps failing"], client: @client, producer_opts: [producer_type: :scalable])

    assert_receive {:telemetry_event, %{event: @diverted, metadata: %{base_topic: ^topic, segment: segment}}},
                   @receive_timeout

    assert segment in [0, 1]
    start_consumer(dlq_topic, "inspection", force_create_topic: false)
    assert_receive {:consumer_started, dlq_worker, %{topic: ^dlq_topic}}, @receive_timeout
    assert_receive {:consumer, ^dlq_worker, %{payload: "keeps failing"} = diverted}, @receive_timeout
    assert origin(diverted) == %{"REAL_TOPIC" => topic, "REAL_SUBSCRIPTION" => "failing"}
  end

  @tag telemetry_listen: [@diverted]
  test "a queue consumer diverts a message that keeps failing on a segment split meanwhile",
       %{namespace: namespace} do
    topic = System.topic(namespace, "dlq-queue-split", "topic")
    dlq_topic = System.topic(namespace, "dlq-queue-split-failing-DLQ", "topic")
    :ok = System.create_scalable_topic(topic, 1)
    start_failing_queue_consumer(topic, max_redelivery: 3)
    assert_receive {:consumer_started, sealed_worker, %{segment: 0}}, @receive_timeout

    Utils.seed_topic(topic, [{"customer-1", "keeps failing"}], client: @client)
    assert_receive {:consumer, ^sealed_worker, %{payload: "keeps failing"}}, @receive_timeout
    :ok = System.split_scalable_segment(topic, 0)
    assert_receive {:consumer, ^sealed_worker, %{payload: "keeps failing"}}, @receive_timeout
    assert_receive {:consumer, ^sealed_worker, %{payload: "keeps failing"}}, @receive_timeout

    assert_receive {:telemetry_event, %{event: @diverted, metadata: %{base_topic: ^topic, segment: 0}}},
                   @receive_timeout

    refute_receive {:consumer, _worker, %{payload: "keeps failing"}}, @quiet_period
    start_consumer(dlq_topic, "inspection", consumer_type: :queue, force_create_topic: false)
    assert_receive {:consumer_started, dlq_worker, %{base_topic: ^dlq_topic}}, @receive_timeout
    assert_receive {:consumer, ^dlq_worker, diverted}, @receive_timeout
    assert origin(diverted) == %{"REAL_TOPIC" => topic, "REAL_SUBSCRIPTION" => "failing"}
  end

  test "a classic consumer diverts to a scalable dead letter topic", %{namespace: namespace} do
    topic = System.topic(namespace, "dlq-classic-to-scalable")
    dlq_topic = System.topic(namespace, "dlq-classic-parked", "topic")
    :ok = System.create_scalable_topic(dlq_topic, 1)

    start_consumer(topic, "failing",
      subscription_type: :shared,
      redelivery_interval: 100,
      dead_letter_policy: [max_redelivery: 1, topic: dlq_topic],
      init_args: [fail_all: true, forward_to: self()]
    )

    start_consumer(dlq_topic, "inspection", consumer_type: :queue)
    assert_receive {:consumer_started, failing_worker, %{topic: ^topic}}, @receive_timeout
    assert_receive {:consumer_started, dlq_worker, %{base_topic: ^dlq_topic}}, @receive_timeout

    Utils.seed_topic(topic, ["keeps failing"], client: @client)
    assert_receive {:consumer, ^failing_worker, %{payload: "keeps failing"}}, @receive_timeout
    assert_receive {:consumer, ^dlq_worker, %{payload: "keeps failing"} = diverted}, @receive_timeout
    assert origin(diverted) == %{"REAL_TOPIC" => topic, "REAL_SUBSCRIPTION" => "failing"}
  end

  test "a worker still diverts while its consumer's root is busy", %{namespace: namespace, broker: broker} do
    client = Utils.start_isolated_client(:dlq_root_busy, broker)
    topic = System.topic(namespace, "dlq-root-busy")
    dlq_topic = System.topic(namespace, "dlq-root-busy-failing-DLQ")
    consumer = start_failing_consumer(topic, client)
    start_consumer(dlq_topic, "inspection", [])
    assert_receive {:consumer_started, failing_worker, %{topic: ^topic}}, @receive_timeout
    assert_receive {:consumer_started, dlq_worker, %{topic: ^dlq_topic}}, @receive_timeout
    listen_for_diverts()

    :ok = :sys.suspend(consumer)
    Utils.seed_topic(topic, ["keeps failing"], client: @client)

    assert_receive {:diverted_by, ^failing_worker}, @receive_timeout
    assert_receive {:consumer, ^dlq_worker, %{payload: "keeps failing"}}, @receive_timeout
  end

  test "a worker finds the dead letter producer again after it restarts", %{namespace: namespace, broker: broker} do
    client = Utils.start_isolated_client(:dlq_producer_restarted, broker)
    topic = System.topic(namespace, "dlq-producer-restarted")
    dlq_topic = System.topic(namespace, "dlq-producer-restarted-failing-DLQ")
    consumer = start_failing_consumer(topic, client)
    start_consumer(dlq_topic, "inspection", [])
    assert_receive {:consumer_started, failing_worker, %{topic: ^topic}}, @receive_timeout
    assert_receive {:consumer_started, dlq_worker, %{topic: ^dlq_topic}}, @receive_timeout
    listen_for_diverts()

    Utils.seed_topic(topic, ["before the restart"], client: @client)
    assert_receive {:diverted_by, ^failing_worker}, @receive_timeout

    child_id = {:dead_letter, dlq_topic}
    :ok = Supervisor.terminate_child(consumer, child_id)
    {:ok, restarted} = Supervisor.restart_child(consumer, child_id)
    :ok = Pulsar.Producer.await_ready(restarted)

    Utils.seed_topic(topic, ["after the restart"], client: @client)
    assert_receive {:diverted_by, ^failing_worker}, @receive_timeout
    assert_receive {:consumer, ^dlq_worker, %{payload: "after the restart"}}, @receive_timeout
  end

  # Telemetry handlers run in the process that emits, so this names the worker that diverted.
  defp listen_for_diverts do
    handler = {__MODULE__, make_ref()}
    :ok = :telemetry.attach(handler, @diverted, &__MODULE__.handle_divert/4, self())
    on_exit(fn -> :telemetry.detach(handler) end)
  end

  @doc false
  def handle_divert(@diverted, _measurements, _metadata, test), do: send(test, {:diverted_by, self()})

  # On a client of its own, so a worker that crashes on every divert cannot use up the restarts
  # of the client the other tests share.
  defp start_failing_consumer(topic, client) do
    consumer =
      start_consumer(topic, "failing",
        client: client,
        subscription_type: :shared,
        redelivery_interval: 100,
        dead_letter_policy: [max_redelivery: 1],
        init_args: [fail_all: true, forward_to: self()]
      )

    :ok = consumer |> Utils.dead_letter_producer() |> Pulsar.Producer.await_ready()
    consumer
  end

  # Waits for the dead letter producer too, so the first message to divert finds it ready.
  defp start_failing_queue_consumer(topic, policy) do
    consumer =
      start_consumer(topic, "failing",
        consumer_type: :queue,
        redelivery_interval: 100,
        dead_letter_policy: policy,
        init_args: [fail_all: true, forward_to: self()]
      )

    :ok = consumer |> Utils.dead_letter_producer() |> Pulsar.Producer.await_ready()
    consumer
  end

  defp origin(diverted), do: Map.take(Pulsar.Message.properties(diverted), ["REAL_TOPIC", "REAL_SUBSCRIPTION"])

  defp start_consumer(topic, subscription, opts) do
    {:ok, consumer} =
      Pulsar.Consumer.start(
        topic,
        subscription,
        DummyConsumer,
        Keyword.merge([client: @client, initial_position: :earliest, init_args: [forward_to: self()]], opts)
      )

    # A consumer on a client of the test's own goes down with that client.
    on_exit(fn -> if Process.alive?(consumer), do: Pulsar.Consumer.stop(consumer) end)
    consumer
  end
end
