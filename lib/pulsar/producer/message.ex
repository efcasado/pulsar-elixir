defmodule Pulsar.Producer.Message do
  @moduledoc false

  # What a caller does to its own message. One worker publishes the messages of all its callers, so
  # it adds only what it alone knows, such as the sequence id.

  alias Pulsar.Protocol
  alias Pulsar.Protocol.Binary.Pulsar.Proto, as: Binary
  alias Pulsar.Protocol.Metadata

  @typedoc "The encoded options of a message, with the keys that route and group it."
  @type t :: %{
          batch?: boolean(),
          encoded: binary(),
          partition_key: String.t() | nil,
          ordering_key: binary() | nil
        }

  @doc """
  Turns the times of a send into milliseconds.
  """
  @spec prepare(keyword()) :: keyword()
  def prepare(opts) do
    opts
    |> fix_delivery()
    |> fix_timestamp(:event_time)
    |> fix_timestamp(:deliver_at_time)
  end

  # A delay counts from this call, however long the send then waits for a producer, or moves
  # between the segments of a scalable topic.
  defp fix_delivery(opts) do
    case {Keyword.pop(opts, :deliver_after), Keyword.get(opts, :deliver_at_time)} do
      {{nil, opts}, _at} ->
        opts

      {{_delay, opts}, at} when not is_nil(at) ->
        opts

      {{delay, opts}, nil} when is_integer(delay) ->
        Keyword.put(opts, :deliver_at_time, System.system_time(:millisecond) + delay)

      {{_delay, _opts}, nil} ->
        raise ArgumentError, ":deliver_after must be an integer number of milliseconds"
    end
  end

  defp fix_timestamp(opts, option) do
    case Keyword.get(opts, option) do
      %DateTime{} = time -> Keyword.put(opts, option, DateTime.to_unix(time, :millisecond))
      _ -> opts
    end
  end

  @doc """
  Encodes the options of a message, as `prepare/1` returns them, for a batch or for an entry of its
  own. A delayed message is always one, as the metadata of a message in a batch has no field for its time.

  Raises for an option that cannot be encoded, so that it fails its caller rather than the worker
  and every send it holds.
  """
  @spec encode(binary(), keyword(), boolean()) :: t()
  def encode(payload, opts, batching?) do
    properties = Protocol.to_key_value_list(Keyword.get(opts, :properties))
    partition_key = Keyword.get(opts, :partition_key)
    ordering_key = Keyword.get(opts, :ordering_key)
    event_time = Keyword.get(opts, :event_time)
    deliver_at_time = Keyword.get(opts, :deliver_at_time)
    batch? = batching? and is_nil(deliver_at_time)

    encoded =
      if batch? do
        Binary.SingleMessageMetadata.encode(%Binary.SingleMessageMetadata{
          payload_size: byte_size(payload),
          properties: properties,
          partition_key: partition_key,
          ordering_key: ordering_key,
          event_time: event_time
        })
      else
        Metadata.Options.encode(%Metadata.Options{
          properties: properties,
          partition_key: partition_key,
          ordering_key: ordering_key,
          event_time: event_time,
          deliver_at_time: deliver_at_time
        })
      end

    %{batch?: batch?, encoded: encoded, partition_key: detach(partition_key), ordering_key: detach(ordering_key)}
  rescue
    error in Protobuf.EncodeError -> reraise ArgumentError, [message: Exception.message(error)], __STACKTRACE__
  end

  # A send can wait for a connection indefinitely, and its keys can be slices of a large binary.
  defp detach(nil), do: nil
  defp detach(key), do: Protocol.detach(key)
end
