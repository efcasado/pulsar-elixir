defmodule Pulsar.Consumer.DeadLetter do
  @moduledoc false

  # The dead letter producer belongs to the consumer that diverts into it, so it hangs off that
  # consumer's Pulsar.Topology root rather than the client's producer branch.

  alias Pulsar.Client
  alias Pulsar.Message
  alias Pulsar.Producer
  alias Pulsar.Producer.Options, as: ProducerOptions

  @managed_producer_options [:topic, :client, :name]

  # The Java client's names, so both ends of a dead letter topic agree on them.
  @real_topic_property "REAL_TOPIC"
  @real_subscription_property "REAL_SUBSCRIPTION"
  @origin_message_id_property "ORIGIN_MESSAGE_ID"

  @doc """
  Attaches a dead letter producer to a consumer's topology. `Pulsar.Topology`'s `:companions`.

  Called with the logical consumer's options before the topology rewrites `:name` and `:topic` per
  partition, so what it builds describes the whole consumer rather than one partition.
  """
  @spec attach(keyword(), pid()) :: {keyword(), [Supervisor.child_spec()]}
  def attach(opts, _root) do
    case topic(opts) do
      nil ->
        {opts, []}

      topic ->
        name = registration(opts)
        {Keyword.merge(opts, dead_letter_producer: name, dead_letter_topic: topic), [child_spec(opts, topic, name)]}
    end
  end

  # Workers find the producer by name rather than asking the consumer's root, which may be waiting
  # on them to stop (#311), and a producer that restarts takes the name over. It sits in the
  # registry the consumer's root is named in, under a key no consumer name can take, so it lives
  # and goes with the same registry as its consumer.
  defp registration(opts) do
    registry = Client.registry(:consumers, Keyword.fetch!(opts, :client))
    {:via, Registry, {registry, {:dead_letter, Keyword.fetch!(opts, :name)}}}
  end

  defp child_spec(opts, topic, registration) do
    consumer_name = Keyword.fetch!(opts, :name)
    # The registry treats an atom and a string with the same text as separate consumer names.
    name_type = if is_atom(consumer_name), do: "atom", else: "string"
    name = "#{consumer_name}-dead-letter-producer-#{name_type}"

    producer_opts = Keyword.merge(producer_options(opts), client: Keyword.fetch!(opts, :client), name: name)

    %{
      id: {:dead_letter, topic},
      start: {Producer, :start_link_owned, [producer_opts, registration]},
      restart: :permanent,
      type: :supervisor
    }
  end

  @doc """
  The options of a consumer's dead letter producer, short of its client and name.

  A scalable topic is published to through the scalable path only, so that is the default for one.
  """
  @spec producer_options(keyword()) :: keyword()
  def producer_options(opts) do
    topic = topic(opts)
    producer_opts = opts |> policy() |> Keyword.get(:producer, [])

    producer_opts =
      if Pulsar.Topic.scalable?(topic),
        do: Keyword.put_new(producer_opts, :producer_type, :scalable),
        else: producer_opts

    Keyword.put(producer_opts, :topic, topic)
  end

  @doc """
  A consumer's dead letter producer, by the name `attach/2` gave it, or `nil` without one.

  Never calls the consumer's root, so a worker can use it while its root is waiting on it.
  """
  @spec producer(GenServer.name() | nil) :: {:ok, pid()} | {:error, :no_dead_letter_producer}
  def producer(nil), do: {:error, :no_dead_letter_producer}

  def producer(name) do
    case GenServer.whereis(name) do
      pid when is_pid(pid) -> {:ok, pid}
      nil -> {:error, :no_dead_letter_producer}
    end
  end

  @doc """
  Publishes one message to the dead letter topic, carrying what identifies it.

  `origin_topic` is where the message was consumed from: the partition for a partitioned classic
  consumer, and the topic it was configured with for a queue consumer. The key is preserved, so a
  `:key_shared` dead letter consumer partitions as it did.
  """
  @spec divert(pid(), Message.t(), String.t(), String.t()) :: :ok | {:error, term()}
  def divert(producer, %Message{} = message, origin_topic, subscription) do
    opts = [
      partition_key: Message.key(message),
      ordering_key: Message.ordering_key(message),
      properties: origin_properties(origin_topic, subscription, message),
      event_time: Message.event_time(message)
    ]

    # An error here reaches the consumer, which matches on :ok and comes down: a dead letter
    # topic that will not take a message is fatal rather than something to carry on from.
    case Producer.send(producer, message.payload, opts) do
      # {:ok, :deduplicated} is acknowledged along with the rest. An error would nack the message
      # into a divert that is still over the redelivery threshold, so it would divert again. The
      # producer already logs and reports what the broker discarded.
      {:ok, _message_id} -> :ok
      {:error, _reason} = error -> error
    end
  end

  @spec origin_properties(String.t(), String.t(), Message.t()) :: %{optional(String.t()) => String.t()}
  def origin_properties(origin_topic, subscription, message) do
    message
    |> Message.properties()
    |> Map.put(@real_topic_property, origin_topic)
    |> Map.put(@real_subscription_property, subscription)
    |> put_origin_message_id(message)
  end

  defp put_origin_message_id(properties, message) do
    case Message.message_id_string(message) do
      nil -> properties
      message_id -> Map.put(properties, @origin_message_id_property, message_id)
    end
  end

  @spec validate_producer_options(term()) :: {:ok, keyword()} | {:error, String.t()}
  def validate_producer_options(opts) when is_list(opts) do
    case Enum.filter(@managed_producer_options, &Keyword.has_key?(opts, &1)) do
      [] -> validate_against_producer_schema(opts)
      managed -> {:error, "#{inspect(managed)} belongs to the consumer and cannot be set here"}
    end
  end

  def validate_producer_options(other), do: {:error, "expected a keyword list, got: #{inspect(other)}"}

  # :topic is required of a producer and supplied by the consumer, so it stands in here only to
  # let the rest be checked while the caller is still holding the consumer's options.
  defp validate_against_producer_schema(opts) do
    case ProducerOptions.validate(Keyword.put(opts, :topic, "validation")) do
      {:ok, _validated} -> {:ok, opts}
      {:error, error} -> {:error, Exception.message(error)}
    end
  end

  defp policy(opts), do: Keyword.get(opts, :dead_letter_policy)

  @doc """
  The dead letter topic of a consumer's options, or `nil` without a dead letter policy.

  Defaults to the base topic rather than the partition or segment a worker happens to hold, so
  every partition or segment of a consumer diverts into one dead letter topic.
  """
  @spec topic(keyword()) :: String.t() | nil
  def topic(opts) do
    case policy(opts) do
      nil ->
        nil

      policy ->
        Keyword.get(policy, :topic) ||
          "#{Keyword.fetch!(opts, :topic)}-#{Keyword.fetch!(opts, :subscription_name)}-DLQ"
    end
  end
end
