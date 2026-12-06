defmodule Pulsar.Consumer.Subscription do
  @moduledoc false

  # How a consumer worker subscribes to its topic, partition or segment, acknowledges on it and
  # reports on it. Pulsar.Consumer.Worker and Pulsar.Consumer.StreamWorker both go through it, so
  # the two subscribe, retry and report the same way. attempt/4 registers the calling process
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
  says that this client's scalable path manages it: see `Pulsar.Protocol.managed_metadata/1`.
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
        metadata: if(is_integer(worker.segment), do: Protocol.managed_metadata(worker.topic), else: [])
      },
      fields
    )
  end

  defp initial_position(:latest), do: :Latest
  defp initial_position(:earliest), do: :Earliest

  @doc """
  Subscribes `worker`, with `fields` set on its `command/2`, on the broker that serves its topic.

  A failure `Pulsar.Backoff.retryable?/1` accepts is retried after a growing wait, however long it
  lasts.

  The broker deletes a sealed segment's topic once it is garbage collected, which can reach the
  worker before the layout or assignment that drops the segment reaches its controller. The
  segment is finished rather than failed, so the worker of a segment, `:segment?`, stops
  normally and stays stopped. By default that is any worker with a segment id, except one that
  reads a regular topic through an active legacy segment, which finds it missing as a classic
  consumer would.
  """
  @spec attempt(worker(), keyword(), non_neg_integer(), keyword()) ::
          {:ok, pid()} | {:retry, pos_integer()} | {:stop, term()}
  def attempt(worker, fields, backoff, opts \\ []) do
    with {:error, reason} <- subscribe(worker, fields) do
      segment? =
        Keyword.get_lazy(opts, :segment?, fn ->
          is_integer(worker.segment) and not Map.get(worker, :regular_topic?, false)
        end)

      if segment? and topic_not_found?(reason) do
        Logger.info("Segment #{worker.segment} of #{worker.base_topic} no longer exists; its consumer stops")
        {:stop, :normal}
      else
        retry_or_stop(worker, reason, backoff)
      end
    end
  end

  defp subscribe(worker, fields) do
    with {:ok, broker_pid} <-
           Resolver.lookup_topic(worker.topic, client: worker.client, connection_slot: worker.connection_slot),
         :ok <- Pulsar.Broker.register_consumer(broker_pid, worker.consumer_id, self()) do
      send_subscribe(broker_pid, worker, fields)
    end
  catch
    # A connection can go down, or not answer, between being chosen and being called, as the
    # producer's registration allows for.
    :exit, reason -> {:error, {:resolver_failed, :exit, reason}}
  end

  # A refused worker leaves the connection that refused it, which would otherwise take it down
  # when it closes, wherever the worker has subscribed since. One that had no answer in time stays:
  # the broker may still subscribe it, and the connection closes that subscription if it stops.
  defp send_subscribe(broker_pid, worker, fields) do
    case Pulsar.Broker.send_request(broker_pid, command(worker, fields)) do
      {:ok, _response} ->
        {:ok, broker_pid}

      {:error, :timeout} = error ->
        error

      {:error, _reason} = error ->
        Pulsar.Broker.forget_consumer(broker_pid, worker.consumer_id)
        error
    end
  end

  defp topic_not_found?({:lookup_failed, :TopicNotFound}), do: true
  defp topic_not_found?({:TopicNotFound, _message}), do: true
  defp topic_not_found?(_reason), do: false

  defp retry_or_stop(worker, reason, backoff) do
    if Backoff.retryable?(reason) do
      wait = Backoff.next(backoff)

      Logger.log(
        Backoff.log_level(wait),
        "Consumer for #{worker.topic} cannot subscribe to #{worker.subscription_name}: #{inspect(reason)}; " <>
          "retrying in #{wait}ms"
      )

      {:retry, wait}
    else
      Logger.error("Consumer for #{worker.topic} cannot subscribe: #{inspect(reason)}")
      {:stop, reason}
    end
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
