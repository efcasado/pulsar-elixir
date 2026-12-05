defmodule Pulsar.Consumer.Subscription do
  @moduledoc false

  # How a consumer worker subscribes to its topic, partition or segment, acknowledges on it and
  # reports on it. Pulsar.Consumer.Worker and Pulsar.Consumer.StreamWorker both go through it, so
  # the two subscribe, retry and report the same way. attempt/5 registers the calling process
  # with the broker, so it runs in the worker.

  alias Pulsar.Backoff
  alias Pulsar.Consumer.Ack
  alias Pulsar.Protocol
  alias Pulsar.Protocol.Binary.Pulsar.Proto, as: Binary
  alias Pulsar.Schema
  alias Pulsar.Topology.Resolver

  require Logger

  @type worker :: Pulsar.Consumer.Worker.t() | Pulsar.Consumer.StreamWorker.t()

  @doc """
  Builds a worker of `module` from its options.

  Option names and struct field names are the same, so `struct/2` carries them across and
  ignores the topology options that are not part of a worker's state.
  """
  @spec init(module(), keyword()) :: worker()
  def init(module, opts) do
    %{
      struct(module, opts)
      | consumer_id: System.unique_integer([:positive, :monotonic]),
        consumer_name: Keyword.get(opts, :name),
        acks: Ack.new(Keyword.take(opts, [:batch_index_ack_enabled, :ack_type])),
        schema: opts |> Keyword.get(:schema) |> schema()
    }
  end

  defp schema(nil), do: nil
  defp schema(opts), do: Schema.new!(opts)

  @doc """
  The command that subscribes `worker`, with `fields` set on top of what every worker sends.

  The worker of a legacy segment, the `persistent://` topic a scalable topic's layout wraps,
  says that this client's scalable path manages it: see `managed_metadata/1`.
  """
  @spec command(worker(), keyword()) :: Binary.CommandSubscribe.t()
  def command(worker, fields \\ []) do
    struct!(
      %Binary.CommandSubscribe{
        topic: worker.topic,
        subscription: worker.subscription_name,
        subType: Protocol.to_subscription_type(worker.subscription_type),
        consumer_id: worker.consumer_id,
        consumer_name: worker.consumer_name,
        initialPosition: initial_position(worker.initial_position),
        durable: worker.durable,
        force_topic_creation: worker.force_create_topic,
        read_compacted: worker.read_compacted,
        schema: Schema.to_binary(worker.schema),
        metadata: if(is_integer(worker.segment), do: managed_metadata(worker.topic), else: [])
      },
      fields
    )
  end

  @doc """
  The metadata that marks a segment worker's subscription to `topic` as V5-managed.

  The broker refuses to migrate a regular topic while a consumer without it is attached, as it
  would any client that knows nothing of scalable topics. Only a legacy segment, a
  `persistent://` topic, needs it.
  """
  @spec managed_metadata(String.t()) :: [Binary.KeyValue.t()]
  def managed_metadata("persistent://" <> _), do: [%Binary.KeyValue{key: "__pulsar.v5.managed", value: "true"}]
  def managed_metadata(_topic), do: []

  defp initial_position(:latest), do: :Latest
  defp initial_position(:earliest), do: :Earliest

  @doc """
  Subscribes `worker`, with `fields` set on its `command/2`, on the broker that serves its topic.

  A failure is retried while `:retry_in` allows, `Pulsar.Backoff.retry_in/3` by default.

  The broker deletes a sealed segment's topic once it is garbage collected, which can reach the
  worker before the layout or assignment that drops the segment reaches its controller. The
  segment is finished rather than failed, so the worker of a segment, `:segment?`, stops
  normally and stays stopped. By default that is any worker with a segment id, except one that
  reads a regular topic through an active legacy segment, which finds it missing as a classic
  consumer would.
  """
  @spec attempt(worker(), keyword(), non_neg_integer(), integer() | :infinity, keyword()) ::
          {:ok, pid()} | {:retry, pos_integer(), non_neg_integer()} | {:stop, term()}
  def attempt(worker, fields, backoff, deadline, opts \\ []) do
    with {:error, reason} <- subscribe(worker, fields) do
      segment? =
        Keyword.get_lazy(opts, :segment?, fn ->
          is_integer(worker.segment) and not Map.get(worker, :regular_topic?, false)
        end)

      if segment? and topic_not_found?(reason) do
        Logger.info("Segment #{worker.segment} of #{worker.base_topic} no longer exists; its consumer stops")
        {:stop, :normal}
      else
        retry_in = Keyword.get(opts, :retry_in, &Backoff.retry_in/3)
        retry_or_give_up(worker, reason, retry_in.(reason, backoff, deadline))
      end
    end
  end

  defp subscribe(worker, fields) do
    with {:ok, broker_pid} <-
           Resolver.lookup_topic(worker.topic, client: worker.client, connection_slot: worker.connection_slot),
         :ok <- Pulsar.Broker.register_consumer(broker_pid, worker.consumer_id, self()),
         {:ok, _response} <- Pulsar.Broker.send_request(broker_pid, command(worker, fields)) do
      {:ok, broker_pid}
    end
  end

  defp topic_not_found?({:lookup_failed, :TopicNotFound}), do: true
  defp topic_not_found?({:TopicNotFound, _message}), do: true
  defp topic_not_found?(_reason), do: false

  defp retry_or_give_up(_worker, _reason, {:retry, _wait, _next} = retry), do: retry

  defp retry_or_give_up(worker, reason, :give_up) do
    Logger.error("Consumer for #{worker.topic} cannot subscribe: #{inspect(reason)}")
    {:stop, reason}
  end

  @doc """
  The command that acknowledges `message_ids` for `worker`.
  """
  @spec ack_command(worker(), [Binary.MessageIdData.t()], atom() | nil) :: Binary.CommandAck.t()
  def ack_command(worker, message_ids, validation_error) do
    %Binary.CommandAck{
      consumer_id: worker.consumer_id,
      ack_type: Protocol.to_ack_type(worker.acks.ack_type),
      message_id: message_ids,
      validation_error: validation_error
    }
  end

  @doc """
  The metadata of every event a consumer worker emits, so that both kinds of worker group the
  same way.
  """
  @spec metadata(worker()) :: map()
  def metadata(worker) do
    %{
      topic: worker.topic,
      base_topic: worker.base_topic,
      partition: worker.partition,
      segment: worker.segment,
      subscription_name: worker.subscription_name,
      consumer_id: worker.consumer_id
    }
  end
end
