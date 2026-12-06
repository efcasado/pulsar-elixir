defmodule Pulsar.Consumer.DeadLetter do
  @moduledoc false

  # A consumer's dead letter producer is a child of the consumer's own root.

  alias Pulsar.Message
  alias Pulsar.Producer
  alias Pulsar.Producer.Options, as: ProducerOptions

  defstruct [:topic, :subscription, :max_redelivery, :table]

  @type t :: %__MODULE__{
          topic: String.t(),
          subscription: String.t(),
          max_redelivery: pos_integer(),
          table: :ets.tid()
        }

  @managed_producer_options [:topic, :client, :name]

  # The Java client's names, so both ends of a dead letter topic agree on them.
  @real_topic_property "REAL_TOPIC"
  @real_subscription_property "REAL_SUBSCRIPTION"
  @origin_message_id_property "ORIGIN_MESSAGE_ID"

  @doc """
  `Pulsar.Topology`'s `:companions` for a consumer: adds `:dead_letter` to its options and its
  producer to its root.
  """
  @spec attach(keyword(), pid()) :: {keyword(), [Supervisor.child_spec()]}
  def attach(opts, _root) do
    case topic(opts) do
      nil ->
        {opts, []}

      topic ->
        # Runs in the root's init, so the root owns the table and is its only writer.
        dead_letter = %__MODULE__{
          topic: topic,
          subscription: Keyword.fetch!(opts, :subscription_name),
          max_redelivery: opts |> policy() |> Keyword.fetch!(:max_redelivery),
          table: :ets.new(__MODULE__, [:set, :protected, read_concurrency: true])
        }

        {Keyword.put(opts, :dead_letter, dead_letter), [child_spec(opts, dead_letter)]}
    end
  end

  defp child_spec(opts, dead_letter) do
    consumer_name = Keyword.fetch!(opts, :name)
    # The registry treats an atom and a string with the same text as separate consumer names.
    name_type = if is_atom(consumer_name), do: "atom", else: "string"
    name = "#{consumer_name}-dead-letter-producer-#{name_type}"

    producer_opts = Keyword.merge(producer_options(opts), client: Keyword.fetch!(opts, :client), name: name)

    %{
      id: {:dead_letter, dead_letter.topic},
      start: {__MODULE__, :start_producer, [producer_opts, dead_letter.table]},
      restart: :permanent,
      type: :supervisor
    }
  end

  @spec start_producer(keyword(), :ets.tid()) :: Supervisor.on_start()
  def start_producer(producer_opts, table) do
    with {:ok, pid} <- Producer.start_link_unregistered(producer_opts) do
      :ets.insert(table, {:producer, pid})
      {:ok, pid}
    end
  end

  @spec producer(t()) :: pid()
  def producer(%__MODULE__{table: table}), do: :ets.lookup_element(table, :producer, 2)

  @doc """
  Publishes `message` to the dead letter topic, naming `origin_topic` as where it was consumed.
  """
  @spec publish(t(), Message.t(), String.t()) :: :ok | {:error, term()}
  def publish(%__MODULE__{} = dead_letter, %Message{} = message, origin_topic) do
    opts = [
      partition_key: Message.key(message),
      ordering_key: Message.ordering_key(message),
      properties: origin_properties(origin_topic, dead_letter.subscription, message),
      event_time: Message.event_time(message)
    ]

    case Producer.send(producer(dead_letter), message.payload, opts) do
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

  @doc """
  The options of a consumer's dead letter producer, short of its client and name.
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

  @spec validate_producer_options(term()) :: {:ok, keyword()} | {:error, String.t()}
  def validate_producer_options(opts) when is_list(opts) do
    case Enum.filter(@managed_producer_options, &Keyword.has_key?(opts, &1)) do
      [] -> validate_against_producer_schema(opts)
      managed -> {:error, "#{inspect(managed)} belongs to the consumer and cannot be set here"}
    end
  end

  def validate_producer_options(other), do: {:error, "expected a keyword list, got: #{inspect(other)}"}

  # The consumer supplies the real topic later; this one only satisfies the schema.
  defp validate_against_producer_schema(opts) do
    case ProducerOptions.validate(Keyword.put(opts, :topic, "validation")) do
      {:ok, _validated} -> {:ok, opts}
      {:error, error} -> {:error, Exception.message(error)}
    end
  end

  @doc """
  The dead letter topic of a consumer's options, or `nil` without a dead letter policy.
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

  defp policy(opts), do: Keyword.get(opts, :dead_letter_policy)
end
