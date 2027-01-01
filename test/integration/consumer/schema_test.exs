defmodule Pulsar.Integration.Consumer.SchemaTest do
  use Pulsar.Test.Case, async: true

  alias Pulsar.Test.Support.DummyConsumer

  test "subscribes with a schema and reads what was published under it", %{namespace: namespace} do
    topic = System.topic(namespace, "consumer-schema-registration-test-#{:erlang.unique_integer([:positive])}")

    producer_pid = start_producer(topic, schema: [type: :String])
    consumer_pid = start_consumer(topic, "schema-sub", schema: [type: :String])

    state = :sys.get_state(consumer_pid)
    assert %{schema: schema} = state
    assert schema.type == :String

    {:ok, _} = Pulsar.Producer.send(producer_pid, "test message")

    assert_receive {:consumer, ^consumer_pid, %{payload: "test message"}}
  end

  test "subscribes without one, and reads a schema-carrying topic anyway", %{namespace: namespace} do
    topic = System.topic(namespace, "consumer-no-schema-test-#{:erlang.unique_integer([:positive])}")

    producer_pid = start_producer(topic, schema: [type: :String])
    consumer_pid = start_consumer(topic, "no-schema-sub")

    state = :sys.get_state(consumer_pid)
    assert state.schema == nil

    {:ok, _} = Pulsar.Producer.send(producer_pid, "test message")

    assert_receive {:consumer, ^consumer_pid, %{payload: "test message"}}
  end

  test "a consumer whose schema the topic will not accept keeps asking instead of becoming ready", %{
    namespace: namespace,
    broker: broker
  } do
    topic = System.topic(namespace, "consumer-schema-compat-test-#{:erlang.unique_integer([:positive])}")
    incompatible_client = Utils.start_isolated_client(:consumer_incompatible_schema, broker)

    start_producer(topic, schema: [type: :String])
    Utils.report_lookups(client: incompatible_client)

    {:ok, consumer_group} =
      Pulsar.Consumer.start(
        topic,
        "incompatible-sub",
        DummyConsumer,
        client: incompatible_client,
        schema: [type: :Int32]
      )

    worker = Utils.await_lookups(consumer_group)

    assert Topology.workers(consumer_group) == [worker]
    assert Pulsar.Consumer.await_ready(consumer_group, timeout: 100) == {:error, :timeout}
  end

  defp start_producer(topic, opts) do
    {:ok, pid} = Pulsar.Producer.start(topic, Keyword.merge([client: @client], opts))

    :ok = Pulsar.Producer.await_ready(pid)

    pid
  end

  defp start_consumer(topic, sub_name, opts \\ []) do
    {:ok, group} =
      Pulsar.Consumer.start(
        topic,
        sub_name,
        DummyConsumer,
        Keyword.merge([client: @client, initial_position: :earliest, init_args: [forward_to: self()]], opts)
      )

    :ok = Pulsar.Consumer.await_ready(group)
    [pid] = Topology.workers(group)
    pid
  end
end
