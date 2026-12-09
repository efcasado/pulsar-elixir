defmodule Pulsar.Topology.Resolver do
  @moduledoc false

  # Resolves broker-owned topology metadata: which broker owns a topic and how many
  # partitions it has. A topic lookup may be redirected across several brokers before
  # reaching the authoritative one.

  alias Pulsar.Protocol.Binary.Pulsar.Proto, as: Binary

  require Logger

  @doc """
  Returns the number of partitions for `topic`.

  Performs a single `partitioned-topic-metadata` lookup against a random broker.
  Returns `{:ok, partitions}` where `partitions` is `0` for a non-partitioned
  topic, or `{:error, reason}` if the lookup failed.
  """
  @spec partition_count(String.t(), keyword()) :: {:ok, non_neg_integer()} | {:error, term()}
  def partition_count(topic, opts \\ []) do
    client = Keyword.get(opts, :client, :default)

    :telemetry.span(
      [:pulsar, :topology, :resolver, :partition_count],
      %{topic: topic, client: client},
      fn ->
        result = do_partition_count(Pulsar.Client.random_broker(client), topic)

        metadata =
          case result do
            {:ok, partitions} ->
              %{success: true, topic: topic, client: client, partition_count: partitions}

            {:error, reason} ->
              %{success: false, topic: topic, client: client, error: reason}
          end

        {result, metadata}
      end
    )
  end

  defp do_partition_count(nil, _topic), do: {:error, :no_broker_available}

  defp do_partition_count(broker, topic) do
    case Pulsar.Broker.partitioned_topic_metadata(broker, topic) do
      {:ok, %{response: :Success, partitions: partitions}} ->
        {:ok, partitions}

      {:ok, %{response: :Failed, error: error}} ->
        {:error, {:partition_metadata_check_failed, error}}

      {:error, reason} ->
        {:error, reason}
    end
  end

  @doc """
  Returns a connection to the broker that owns `topic`, following lookup redirects to the
  authoritative one.

  Redirect lookups are stateless request/response operations, so they may use any live sibling
  and fail fast when its socket is disconnected. The final connection is checked out from
  `:connection_slot` when supplied, keeping a producer or consumer on the slot its topology owns.
  """
  @spec lookup_topic(String.t(), keyword()) :: {:ok, pid()} | {:error, any()}
  def lookup_topic(topic, opts \\ []) do
    client = Keyword.get(opts, :client, :default)
    connection_slot = Keyword.get(opts, :connection_slot, :random)

    :telemetry.span(
      [:pulsar, :topology, :resolver, :lookup_topic],
      %{topic: topic, client: client},
      fn ->
        result =
          lookup_topic(
            Pulsar.Client.random_broker(client),
            topic,
            false,
            client,
            connection_slot
          )

        metadata = %{success: match?({:ok, _}, result), topic: topic, client: client}
        {result, metadata}
      end
    )
  end

  defp lookup_topic(nil, _topic, _authoritative, _client, _connection_slot), do: {:error, :no_broker_available}

  defp lookup_topic(broker, topic, authoritative, client, connection_slot) do
    case Pulsar.Broker.lookup_topic(broker, topic, authoritative) do
      {:ok, %{response: :Connect} = response} ->
        Pulsar.Client.start_broker(get_broker_url(response),
          client: client,
          connection_slot: connection_slot
        )

      {:ok, %{response: :Redirect, authoritative: authoritative} = response} ->
        case Pulsar.Client.start_broker(get_broker_url(response), client: client) do
          {:ok, broker} ->
            lookup_topic(broker, topic, authoritative, client, connection_slot)

          {:error, reason} ->
            Logger.debug("Cannot reach the broker a lookup redirected to: #{inspect(reason)}")
            {:error, reason}
        end

      {:ok, %{response: :Failed, error: error}} ->
        Logger.debug("Topic lookup failed: #{inspect(error)}")
        {:error, {:lookup_failed, error}}

      {:error, reason} ->
        Logger.debug("Topic lookup error: #{inspect(reason)}")
        {:error, reason}
    end
  end

  @doc """
  Opens a session following the segment layout of the scalable topic `topic`, on the broker that
  owns it, and returns that broker with the session id. See `Pulsar.Broker.open_scalable_session/4`
  for what `watcher` then receives.

  ## Options

    * `:client` - the client to look the topic up through (default: `:default`)
    * `:create_if_missing` - whether the broker may create a topic that does not exist yet,
      subject to its auto-creation policy (default: `true`)
  """
  @spec watch_scalable_topic(String.t(), pid(), keyword()) :: {:ok, pid(), non_neg_integer()} | {:error, term()}
  def watch_scalable_topic(topic, watcher, opts \\ []) do
    client = Keyword.get(opts, :client, :default)

    command = %Binary.CommandScalableTopicLookup{
      topic: topic,
      create_if_missing: Keyword.get(opts, :create_if_missing, true)
    }

    :telemetry.span(
      [:pulsar, :topology, :resolver, :watch_scalable_topic],
      %{topic: topic, client: client},
      fn ->
        result =
          with {:ok, broker} <- lookup_topic(topic, client: client),
               {:ok, session_id} <- Pulsar.Broker.open_scalable_session(broker, watcher, command) do
            {:ok, broker, session_id}
          end

        {result, %{success: match?({:ok, _broker, _session_id}, result), topic: topic, client: client}}
      end
    )
  end

  @spec subscribe_scalable_topic(String.t() | nil, pid(), Binary.CommandScalableTopicSubscribe.t(), atom() | pid()) ::
          {:ok, pid(), non_neg_integer()} | {:error, term()}
  def subscribe_scalable_topic(url, lookup_broker, command, client) do
    with {:ok, broker} <- scalable_controller(url, lookup_broker, client),
         {:ok, id} <- Pulsar.Broker.open_scalable_session(broker, self(), command) do
      {:ok, broker, id}
    end
  end

  defp scalable_controller(url, lookup_broker, _client) when url in [nil, ""], do: {:ok, lookup_broker}
  defp scalable_controller(url, _lookup_broker, client), do: Pulsar.Client.start_broker(url, client: client)

  defp get_broker_url(%{brokerServiceUrl: service_url, brokerServiceUrlTls: service_url_tls}) do
    service_url_tls || service_url
  end
end
