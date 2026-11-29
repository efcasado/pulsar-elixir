defmodule Pulsar.StreamConsumer.Options do
  @moduledoc false

  alias Pulsar.QueueConsumer.Options, as: QueueOptions

  @refused Keyword.merge(QueueOptions.refused(),
             start_message_id: "a message id names a position in one segment only; use :initial_position",
             start_timestamp: "seeking a segment cursor on attachment can rewind a live stream subscription",
             redelivery_interval: "negative acknowledgement can reorder deliveries on an ordered stream"
           )
  @decided Keyword.merge(QueueOptions.decided(), subscription_type: :assigned, ack_type: :cumulative)
  @schema Keyword.drop(QueueOptions.schema(), Keyword.keys(@refused))

  @spec docs() :: String.t()
  def docs, do: NimbleOptions.docs(@schema)

  @spec validate!(keyword()) :: keyword()
  def validate!(opts), do: QueueOptions.validate!(opts, Pulsar.StreamConsumer, @schema, @decided, @refused)

  @spec to_consumer_options(keyword()) :: keyword()
  def to_consumer_options(opts), do: opts |> Keyword.merge(@decided) |> Keyword.put(:scalable_consumer_type, :stream)
end
