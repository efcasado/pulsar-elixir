defmodule Pulsar.Producer.Message do
  @moduledoc false

  # What a caller does to its own message. One worker publishes the messages of all its callers, so
  # it adds only what it alone knows, such as the sequence id.

  alias Pulsar.Protocol
  alias Pulsar.Protocol.Binary.Pulsar.Proto, as: Binary

  @typedoc """
  The options of a message, in the metadata that carries them: that of a message in a batch, or that
  of an entry.
  """
  @type t :: %Binary.SingleMessageMetadata{} | %Binary.MessageMetadata{}

  @doc """
  Checks the options of a send, and turns its times into milliseconds and its properties into
  key-value pairs. Raises for one that cannot be encoded, so that it fails its caller rather than the worker
  and every send it holds.
  """
  @spec prepare(keyword()) :: keyword()
  def prepare(opts) do
    opts =
      opts
      |> fix_delivery()
      |> fix_timestamp(:event_time, 0..0xFFFFFFFFFFFFFFFF)
      |> fix_timestamp(:deliver_at_time, -0x8000000000000000..0x7FFFFFFFFFFFFFFF)
      |> fix_properties()

    check_partition_key(Keyword.get(opts, :partition_key))
    opts
  end

  defp check_partition_key(nil), do: :ok
  defp check_partition_key(key) when is_binary(key), do: check_utf8(key, :partition_key)
  defp check_partition_key(_key), do: raise(ArgumentError, ":partition_key must be a binary")

  defp fix_properties(opts) do
    case Keyword.get(opts, :properties) do
      nil ->
        opts

      properties when is_map(properties) ->
        Keyword.put(
          opts,
          :properties,
          Enum.map(properties, fn {name, value} -> %Binary.KeyValue{key: property(name), value: property(value)} end)
        )
    end
  end

  defp property(term) do
    string = to_string(term)
    check_utf8(string, :properties)
    Protocol.detach(string)
  end

  defp check_utf8(string, option) do
    if not is_binary(:unicode.characters_to_binary(string)),
      do: raise(ArgumentError, "#{inspect(option)} must be valid UTF-8, got: #{inspect(string)}")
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

  defp fix_timestamp(opts, option, range) do
    case Keyword.get(opts, option) do
      nil ->
        opts

      %DateTime{} = time ->
        opts |> Keyword.put(option, DateTime.to_unix(time, :millisecond)) |> fix_timestamp(option, range)

      time ->
        if is_integer(time) and time in range,
          do: opts,
          else: raise(ArgumentError, "invalid #{inspect(option)}: #{inspect(time)}")
    end
  end

  @doc """
  The metadata for the options of a message, as `prepare/1` returns them. A delayed message is an
  entry of its own, as the metadata of a message in a batch has no field for its time.
  """
  @spec metadata(keyword(), boolean()) :: t()
  def metadata(opts, batching?) do
    properties = Keyword.get(opts, :properties) || []
    partition_key = key(opts, :partition_key)
    ordering_key = key(opts, :ordering_key)
    event_time = Keyword.get(opts, :event_time)
    deliver_at_time = Keyword.get(opts, :deliver_at_time)

    if batching? and is_nil(deliver_at_time) do
      %Binary.SingleMessageMetadata{
        properties: properties,
        partition_key: partition_key,
        ordering_key: ordering_key,
        event_time: event_time
      }
    else
      %Binary.MessageMetadata{
        properties: properties,
        partition_key: partition_key,
        ordering_key: ordering_key,
        event_time: event_time,
        deliver_at_time: deliver_at_time
      }
    end
  end

  # A send can wait for a connection indefinitely, and its keys can be slices of a large binary.
  defp key(opts, option) do
    if key = Keyword.get(opts, option), do: Protocol.detach(key)
  end
end
