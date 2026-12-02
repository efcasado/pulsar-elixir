defmodule Pulsar.Integration.Producer.CompressionTest do
  use Pulsar.Test.Case, async: true

  alias Pulsar.Test.Support.DummyConsumer

  setup_all %{namespace: namespace} do
    %{topic: System.topic(namespace, "producer-compression-test")}
  end

  setup_all %{topic: topic} do
    :ok = System.create_topic(topic)
  end

  test "a consumer decodes what every codec produced, without being told which", %{topic: topic} do
    {:ok, _} =
      Pulsar.Producer.start(
        topic,
        producer_options("none", :none)
      )

    {:ok, _} =
      Pulsar.Producer.start(
        topic,
        producer_options("lz4", :lz4)
      )

    {:ok, _} =
      Pulsar.Producer.start(
        topic,
        producer_options("zlib", :zlib)
      )

    {:ok, _} =
      Pulsar.Producer.start(
        topic,
        producer_options("zstd", :zstd)
      )

    {:ok, _} =
      Pulsar.Producer.start(
        topic,
        producer_options("snappy", :snappy)
      )

    # A codec's options are the producer's own: nothing on the wire says which level wrote
    # the frame, and a consumer reads it the same way.
    {:ok, _} =
      Pulsar.Producer.start(
        topic,
        producer_options("zstd-max", {:zstd, level: 22})
      )

    {:ok, consumer_pid} =
      Pulsar.Consumer.start(
        topic,
        "compression-test",
        DummyConsumer,
        subscription_options()
      )

    :ok = Pulsar.Consumer.await_ready(consumer_pid)
    [consumer] = Topology.workers(consumer_pid)

    {:ok, _} = Pulsar.Producer.send("none", "Hello, world!", client: @client)
    {:ok, _} = Pulsar.Producer.send("lz4", "Hello, world!", client: @client)
    {:ok, _} = Pulsar.Producer.send("zstd", "Hello, world!", client: @client)
    {:ok, _} = Pulsar.Producer.send("zlib", "Hello, world!", client: @client)
    {:ok, _} = Pulsar.Producer.send("snappy", "Hello, world!", client: @client)
    {:ok, _} = Pulsar.Producer.send("zstd-max", "Hello, world!", client: @client)

    for _codec <- 1..6 do
      assert_receive {:consumer, ^consumer, %{payload: "Hello, world!"}}
    end
  end

  defp producer_options(name, compression) do
    [
      client: @client,
      name: name,
      compression: compression
    ]
  end

  defp subscription_options do
    [client: @client, init_args: [forward_to: self()]]
  end
end
