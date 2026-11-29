defmodule Pulsar.QueueConsumer.Options do
  @moduledoc false

  alias Pulsar.Consumer.Options, as: ConsumerOptions

  # A queue consumer takes every consumer option except these. It reads every segment on a
  # shared, durable subscription and acknowledges each message on its own, and it follows the
  # layout over a session, so there is nothing to poll.
  @decided [
    subscription_type: :shared,
    ack_type: :individual,
    durable: true,
    read_compacted: false,
    partition_discovery_interval_ms: false
  ]

  @refused [
    dead_letter_policy:
      "the dead letter topic would have to be a scalable topic, which this client cannot produce to yet",
    start_message_id: "a message id names a position in one segment only; use :start_timestamp or :initial_position"
  ]

  # Where a consumer option means something narrower for a queue consumer.
  @docs [
    topic: "Scalable topic to consume, a `topic://` name.",
    name: """
    Name the logical consumer is registered under. Defaults to
    `"<topic>-<subscription_name>"`. Each segment's worker is named after it.
    """,
    force_create_topic: """
    Let the broker create the scalable topic if it does not exist, subject to its auto-creation
    policy. Segment topics are never created by the consumer.
    """,
    batch_index_ack_enabled: """
    Tell the broker which messages of a batch an ack covers, so that redelivery returns only the
    ones still outstanding instead of the whole entry. It can cost one ack command per message
    rather than one per entry.

    **Requires `acknowledgmentAtBatchIndexLevelEnabled=true` on the broker.** Without it the
    broker ignores the set and acknowledges the whole entry, losing the messages batched
    alongside the acked one.
    """
  ]

  @schema Enum.reduce(
            @docs,
            Keyword.drop(ConsumerOptions.schema(), Keyword.keys(@decided) ++ Keyword.keys(@refused)),
            fn {key, doc}, schema -> Keyword.update!(schema, key, &Keyword.put(&1, :doc, doc)) end
          )

  @spec schema() :: keyword()
  def schema, do: @schema

  @spec docs() :: String.t()
  def docs, do: NimbleOptions.docs(@schema)

  @doc false
  @spec decided() :: keyword()
  def decided, do: @decided

  @doc false
  @spec refused() :: keyword()
  def refused, do: @refused

  @doc """
  Validates queue consumer options, and answers them as given, with their defaults.

  Validating what it answers gives the same options back, which starting from declared or
  stored options relies on.
  """
  @spec validate!(keyword()) :: keyword()
  def validate!(opts) do
    validate!(opts, Pulsar.QueueConsumer, @schema, @decided, @refused)
  end

  @doc false
  def validate!(opts, module, schema, decided, refused) do
    if Keyword.keyword?(opts), do: refuse_consumer_options!(opts, module, decided, refused)

    opts = NimbleOptions.validate!(opts, schema)
    topic = Keyword.fetch!(opts, :topic)
    ConsumerOptions.refuse_segment_topic!(topic)

    if !Pulsar.Topic.scalable?(topic) do
      raise ArgumentError,
            "#{inspect(module)} consumes scalable topics (topic://), got: #{inspect(topic)}. " <>
              "Use Pulsar.Consumer for other topics."
    end

    ConsumerOptions.validate_flow!(opts)
  end

  # The consumer options a queue consumer starts with: its own, validated, and what it decides.
  @doc false
  @spec to_consumer_options(keyword()) :: keyword()
  def to_consumer_options(opts), do: Keyword.merge(opts, @decided)

  defp refuse_consumer_options!(opts, module, decided, refused) do
    Enum.each(opts, fn {key, _value} ->
      cond do
        Keyword.has_key?(decided, key) ->
          raise ArgumentError, decided_option_message(module, key, decided[key])

        Keyword.has_key?(refused, key) ->
          raise ArgumentError, "#{inspect(key)} is not supported by #{inspect(module)}: #{refused[key]}"

        true ->
          :ok
      end
    end)
  end

  defp decided_option_message(module, :subscription_type, :assigned) do
    ":subscription_type is decided by #{inspect(module)} from the broker's segment assignment"
  end

  defp decided_option_message(module, key, value) do
    "#{inspect(key)} is decided by #{inspect(module)}, which always uses #{inspect(value)}"
  end
end
