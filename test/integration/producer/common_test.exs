defmodule Pulsar.Integration.Producer.CommonTest do
  use Pulsar.Test.Case, async: true

  @opened [:pulsar, :producer, :opened, :stop]
  @closed [:pulsar, :producer, :closed, :stop]
  @published [:pulsar, :producer, :message, :published]

  setup_all %{namespace: namespace} do
    %{topic: System.topic(namespace, "producer-common-test")}
  end

  setup_all %{topic: topic} do
    :ok = System.create_topic(topic)
  end

  test "reports a producer name nothing is registered under" do
    assert {:error, :not_found} =
             Pulsar.Producer.send("non-existent-producer-group", "message", client: @client)
  end

  test "refuses a consumer root instead of waiting on a reply that never comes", %{topic: topic} do
    {:ok, consumer} =
      Pulsar.Consumer.start(topic, "producer-common-consumer", Pulsar.Test.Support.DummyConsumer, client: @client)

    :ok = Pulsar.Consumer.await_ready(consumer)
    workers = Topology.workers(consumer)

    assert Pulsar.Producer.send(consumer, "message", timeout: 1_000) == {:error, :not_found}
    assert Topology.workers(consumer) == workers

    :ok = Pulsar.Consumer.stop(consumer)
  end

  test "await_ready/2 waits for the producer to register, and honours its timeout", %{topic: topic} do
    {:ok, producer} =
      Pulsar.Producer.start(topic,
        client: @client,
        name: "delayed-producer",
        startup_delay_ms: 500
      )

    assert :ok = Topology.await_ready(producer, 1_000)
    assert Pulsar.Producer.await_ready(producer, timeout: 25) == {:error, :timeout}
    assert :ok = Pulsar.Producer.await_ready(producer)
    assert {:ok, _message_id} = Pulsar.Producer.send(producer, "ready")
    assert :ok = Pulsar.Producer.stop(producer, client: @client)
  end

  @tag telemetry_listen: [@opened]
  test "the same default name works from separate clients and survives producer recreation", %{
    topic: base_topic,
    broker: broker
  } do
    other = Module.concat(@client, Other)
    start_supervised!({Pulsar.Client, name: other, host: broker.service_url})
    topic = base_topic <> "-default-name"
    name = "#{topic}-producer"

    [{first, first_name}, {_second, second_name}] =
      for client <- [@client, other] do
        {:ok, producer} = Pulsar.Producer.start(topic, client: client)
        on_exit(fn -> Pulsar.Producer.stop(producer) end)

        assert :ok = Pulsar.Producer.await_ready(name, client: client)

        assert_receive {:telemetry_event,
                        %{event: @opened, metadata: %{topic: ^topic, success: true, producer_name: broker_name}}}

        {producer, broker_name}
      end

    assert first_name != second_name

    for client <- [@client, other] do
      assert {:ok, _message_id} = Pulsar.Producer.send(name, "hello", client: client)
    end

    assert :ok = Pulsar.Producer.stop(first)
    {:ok, replacement} = Pulsar.Producer.start(topic, client: @client)
    on_exit(fn -> Pulsar.Producer.stop(replacement) end)
    assert :ok = Pulsar.Producer.await_ready(name, client: @client)

    assert_receive {:telemetry_event,
                    %{event: @opened, metadata: %{topic: ^topic, success: true, producer_name: ^first_name}}}

    assert {:ok, _message_id} = Pulsar.Producer.send(name, "hello again", client: @client)
  end

  @tag telemetry_listen: [@opened, @closed, @published]
  test "reports opening, publishing and closing as it goes", %{topic: topic} do
    producer_group_name = "my-producer"

    assert {:ok, group_pid} =
             Pulsar.Producer.start(topic <> "-lifecycle",
               client: @client,
               name: producer_group_name
             )

    :ok = Pulsar.Producer.await_ready(group_pid)
    [producer] = Topology.workers(group_pid)
    worker_name = :sys.get_state(producer).producer_name
    assert worker_name == "#{producer_group_name}-1"

    assert_receive {:telemetry_event, %{event: @opened, metadata: %{success: true, producer_name: ^worker_name}}}

    refute_receive {:telemetry_event, %{event: @opened, metadata: %{producer_name: ^worker_name}}}

    assert {:ok, message_id_data} = Pulsar.Producer.send(producer_group_name, "Hello, Pulsar!", client: @client)

    assert message_id_data.ledgerId
    assert message_id_data.entryId

    assert {:ok, _message_id_data2} = Pulsar.Producer.send(group_pid, "Another message with pid!")

    for _published <- 1..2 do
      assert_receive {:telemetry_event, %{event: @published, metadata: %{producer_name: ^worker_name}}}
    end

    refute_receive {:telemetry_event, %{event: @published, metadata: %{producer_name: ^worker_name}}}

    ref = Process.monitor(producer)
    assert :ok = Pulsar.Producer.stop(group_pid)
    assert_receive {:DOWN, ^ref, :process, ^producer, _reason}

    assert_receive {:telemetry_event, %{event: @closed, metadata: %{success: true, producer_name: ^worker_name}}}

    refute_receive {:telemetry_event, %{event: @closed, metadata: %{producer_name: ^worker_name}}}
  end

  test "send_async/3 answers every caller, whatever order they are awaited in", %{topic: topic} do
    {:ok, producer} =
      Pulsar.Producer.start(topic,
        client: @client,
        name: "async-producer"
      )

    assert :ok = Pulsar.Producer.await_ready(producer)

    refs =
      Enum.map(["one", "two", "three"], fn payload ->
        assert {:ok, ref} = Pulsar.Producer.send_async(producer, payload)
        ref
      end)

    for ref <- Enum.reverse(refs) do
      assert {:ok, message_id} = Pulsar.Producer.await(ref)
      assert message_id.ledgerId
      assert message_id.entryId
    end

    assert :ok = Pulsar.Producer.stop(producer, client: @client)
  end
end
