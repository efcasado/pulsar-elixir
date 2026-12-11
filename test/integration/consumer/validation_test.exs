defmodule Pulsar.Integration.Consumer.ValidationTest do
  use Pulsar.Test.Case, async: true

  alias Pulsar.Protocol.Binary.Pulsar.Proto, as: Binary
  alias Pulsar.Test.Support.Delivery

  @consumer_callback Pulsar.Test.Support.DummyConsumer

  setup_all %{namespace: namespace} do
    %{topic: System.topic(namespace, "validation")}
  end

  setup %{topic: topic} do
    name = "validation-consumer-#{:erlang.unique_integer([:positive])}"

    {:ok, group_pid} =
      Pulsar.Consumer.start(
        topic,
        name,
        @consumer_callback,
        client: @client,
        name: name,
        init_args: [forward_to: self()]
      )

    :ok = Pulsar.Consumer.await_ready(group_pid)
    [consumer_pid] = Topology.workers(group_pid)

    on_exit(fn -> Pulsar.Consumer.stop(group_pid) end)

    %{consumer: consumer_pid}
  end

  test "a callback without handle_invalid_message/2 never sees an invalid message", %{topic: topic} do
    defmodule PlainConsumer do
      @moduledoc false
      use Pulsar.Consumer.Callback

      def init(notify_pid, _context), do: {:ok, notify_pid}

      def handle_message(message, notify_pid) do
        send(notify_pid, {:handled, message})
        {:ok, notify_pid}
      end
    end

    name = "validation-plain-#{:erlang.unique_integer([:positive])}"

    {:ok, group_pid} =
      Pulsar.Consumer.start(topic, name, PlainConsumer, client: @client, name: name, init_args: self())

    :ok = Pulsar.Consumer.await_ready(group_pid)
    [consumer] = Topology.workers(group_pid)
    on_exit(fn -> Pulsar.Consumer.stop(group_pid) end)

    command = %Binary.CommandMessage{consumer_id: 1, message_id: %Binary.MessageIdData{ledgerId: 9, entryId: 9}}
    send(consumer, {:broker_message, Delivery.corrupt(command, <<255>>)})

    # handle_message/2 can trust what it is given, so it is never called for this.
    refute_receive {:handled, _message}, 500

    assert Pulsar.Consumer.topic(consumer) == topic
  end

  test "the consumer survives acknowledging it against a real broker", %{topic: topic} = ctx do
    command = %Binary.CommandMessage{
      consumer_id: 1,
      message_id: %Binary.MessageIdData{ledgerId: 2, entryId: 2}
    }

    send(ctx.consumer, {:broker_message, Delivery.malformed_metadata(command, <<0>>)})

    # Reaching the callback means the ack went out. Had the broker rejected the
    # validation error on it, it would have closed the connection.
    assert_receive {:consumer, _pid, _message}

    assert Pulsar.Consumer.topic(ctx.consumer) == topic
    assert Process.alive?(ctx.consumer)
  end
end
