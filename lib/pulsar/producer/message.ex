defmodule Pulsar.Producer.Message do
  @moduledoc false

  # What a caller does to its own message. One worker publishes the messages of all its callers, so
  # it adds only what it alone knows, such as the sequence id. Protobuf reads fields in any order.

  import Bitwise

  alias Pulsar.Protocol.Binary.Pulsar.Proto, as: Binary
  alias Pulsar.Protocol.Codec

  @typedoc "The encoded options of a message, with the keys that route and group it."
  @type t :: %{
          fields: binary(),
          batch?: boolean(),
          partition_key: String.t() | nil,
          ordering_key: binary() | nil
        }

  # The bytes that announce each option, which a message in a batch numbers differently.
  announced = fn module, options ->
    %{field_props: props, field_tags: tags} = module.__message_props__()
    Map.new(options, &{&1, IO.iodata_to_binary(props[Map.fetch!(tags, &1)].encoded_fnum)})
  end

  @options [:properties, :partition_key, :ordering_key, :event_time]
  @batched announced.(Binary.SingleMessageMetadata, @options)
  @unbatched announced.(Binary.MessageMetadata, [:deliver_at_time | @options])

  @doc """
  Checks the options of a send, and turns its times into milliseconds and its properties into
  strings. Raises for one that cannot be encoded, so that it fails its caller rather than the worker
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
        Keyword.put(opts, :properties, Enum.map(properties, fn {name, value} -> {property(name), property(value)} end))
    end
  end

  defp property(term) do
    string = to_string(term)
    check_utf8(string, :properties)
    string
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
  Encodes the options of a message as fields of a `SingleMessageMetadata` when it joins a batch, and
  of a `MessageMetadata` when it is published on its own, as a delayed one always is.

  Takes the options as `prepare/1` returns them.
  """
  @spec encode(keyword(), boolean()) :: t()
  def encode(opts, batching?) do
    partition_key = Keyword.get(opts, :partition_key)
    ordering_key = Keyword.get(opts, :ordering_key)
    deliver_at_time = Keyword.get(opts, :deliver_at_time)
    batch? = batching? and is_nil(deliver_at_time)
    keys = if batch?, do: @batched, else: @unbatched

    fields =
      <<>>
      |> put_properties(keys.properties, Keyword.get(opts, :properties))
      |> put_binary(keys.partition_key, partition_key)
      |> put_event_time(keys.event_time, Keyword.get(opts, :event_time))
      |> put_binary(keys.ordering_key, ordering_key)
      |> put_deliver_at_time(deliver_at_time)

    %{fields: fields, batch?: batch?, partition_key: partition_key, ordering_key: ordering_key}
  end

  defp put_properties(encoded, _key, nil), do: encoded

  defp put_properties(encoded, key, properties) do
    Enum.reduce(properties, encoded, fn {name, value}, encoded ->
      name_size = Codec.varint(byte_size(name))
      value_size = Codec.varint(byte_size(value))
      size = Codec.varint(2 + byte_size(name_size) + byte_size(name) + byte_size(value_size) + byte_size(value))

      <<encoded::binary, key::binary, size::binary, 1::5, 2::3, name_size::binary, name::binary, 2::5, 2::3,
        value_size::binary, value::binary>>
    end)
  end

  defp put_binary(encoded, _key, nil), do: encoded

  defp put_binary(encoded, key, binary) when is_binary(binary),
    do: <<encoded::binary, key::binary, Codec.varint(byte_size(binary))::binary, binary::binary>>

  defp put_event_time(encoded, _key, time) when time in [nil, 0], do: encoded

  defp put_event_time(encoded, key, time), do: <<encoded::binary, key::binary, Codec.varint(time)::binary>>

  defp put_deliver_at_time(encoded, nil), do: encoded

  # Protobuf encodes a signed integer as the unsigned one with the same 64 bits.
  defp put_deliver_at_time(encoded, time),
    do: <<encoded::binary, @unbatched.deliver_at_time::binary, Codec.varint(time &&& 0xFFFFFFFFFFFFFFFF)::binary>>
end
