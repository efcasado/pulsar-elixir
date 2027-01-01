defmodule Pulsar.Protocol.Metadata do
  @moduledoc false

  # The metadata of messages: a `MessageMetadata` for each entry, and a `SingleMessageMetadata` for
  # each message in a batch. Producers write it straight to bytes, since filling the structs makes
  # a worker collect garbage more often. They write it in parts that are joined later, which works
  # because protobuf reads fields in any order.

  import Bitwise

  alias Protobuf.Wire
  alias Protobuf.Wire.Varint
  alias Pulsar.Protocol.Binary.Pulsar.Proto, as: Binary
  alias Pulsar.Protocol.Codec

  # The bytes that announce each field, which the functions below hold as constants.
  keys = fn module ->
    for {_tag, field} <- module.__message_props__().field_props, into: %{} do
      {field.name_atom, IO.iodata_to_binary(field.encoded_fnum)}
    end
  end

  entry_keys = keys.(Binary.MessageMetadata)
  single_keys = keys.(Binary.SingleMessageMetadata)
  key_value_keys = keys.(Binary.KeyValue)

  @options [:properties, :partition_key, :ordering_key, :event_time]
  @entry_options Map.take(entry_keys, @options)
  @single_options Map.take(single_keys, @options)

  # Goes in front of the metadata of an entry. The last value of a field wins, so a count in the
  # metadata replaces it.
  @no_batch_count entry_keys.num_messages_in_batch <> <<0>>

  @compressions %{none: :NONE, lz4: :LZ4, zlib: :ZLIB, zstd: :ZSTD, snappy: :SNAPPY}

  @typedoc "What every entry of a producer says about itself."
  @type entry :: %{
          producer_name: String.t(),
          sequence_id: integer(),
          publish_time: non_neg_integer(),
          uncompressed_size: non_neg_integer(),
          compression: atom(),
          schema_version: binary() | nil
        }

  @doc """
  Encodes the metadata of an entry, followed by the encoded `fields` of a batch or a chunk.
  """
  @spec encode_entry(entry(), binary()) :: binary()
  def encode_entry(entry, fields) do
    %{producer_name: name, sequence_id: id, publish_time: time, uncompressed_size: size} = entry

    <<unquote(entry_keys.producer_name), Varint.encode(byte_size(name))::binary, name::binary,
      unquote(entry_keys.sequence_id), Varint.encode(id)::binary, unquote(entry_keys.publish_time),
      Varint.encode(time)::binary, unquote(entry_keys.uncompressed_size), Varint.encode(size)::binary,
      encode_format(entry)::binary, fields::binary>>
  end

  # Brokers give a topic without a schema an empty version.
  defp encode_format(%{compression: :none, schema_version: version}) when is_binary(version),
    do: <<unquote(entry_keys.schema_version), Varint.encode(byte_size(version))::binary, version::binary>>

  defp encode_format(%{compression: compression, schema_version: version}),
    do: encode(compression: Map.fetch!(@compressions, compression), schema_version: version)

  @doc """
  Encodes the given fields of a `MessageMetadata`, except those that are `nil`.

  Unlike `Binary.MessageMetadata.encode/1`, it writes a field that holds its default. A batch of one
  needs that, as its count is what tells it from a message published on its own.
  """
  @spec encode(keyword()) :: binary()
  def encode(fields) do
    IO.iodata_to_binary(for {name, value} when not is_nil(value) <- fields, do: encode_field(name, value))
  end

  for {_tag, %{repeated?: false} = field} <- Binary.MessageMetadata.__message_props__().field_props do
    key = IO.iodata_to_binary(field.encoded_fnum)

    defp encode_field(unquote(field.name_atom), value),
      do: [unquote(key), Wire.encode(unquote(Macro.escape(field.type)), value)]
  end

  @doc """
  Encodes the metadata of a message in a batch, with its size in front, from its encoded options.
  """
  @spec encode_single(binary(), non_neg_integer(), integer()) :: binary()
  def encode_single(options, payload_size, sequence_id) do
    payload_size = Varint.encode(payload_size)
    id = Varint.encode(sequence_id)
    size = byte_size(options) + 2 + byte_size(payload_size) + byte_size(id)

    <<size::32, options::binary, unquote(single_keys.payload_size), payload_size::binary,
      unquote(single_keys.sequence_id), id::binary>>
  end

  @doc """
  Encodes the options of a message, as `Pulsar.Producer.Message.prepare/1` returns them, for
  `encode_single/3` if the message joins a batch, and to follow `encode_entry/2` if it does not.
  """
  @spec encode_options(keyword(), boolean()) :: binary()
  def encode_options(opts, batch?) do
    keys = if batch?, do: @single_options, else: @entry_options

    <<>>
    |> put_properties(keys.properties, Keyword.get(opts, :properties))
    |> put_binary(keys.partition_key, Keyword.get(opts, :partition_key))
    |> put_event_time(keys.event_time, Keyword.get(opts, :event_time))
    |> put_binary(keys.ordering_key, Keyword.get(opts, :ordering_key))
    |> put_deliver_at_time(Keyword.get(opts, :deliver_at_time))
  end

  defp put_properties(encoded, _key, nil), do: encoded

  defp put_properties(encoded, key, properties) do
    Enum.reduce(properties, encoded, fn {name, value}, encoded ->
      name_size = Varint.encode(byte_size(name))
      value_size = Varint.encode(byte_size(value))
      size = Varint.encode(2 + byte_size(name_size) + byte_size(name) + byte_size(value_size) + byte_size(value))

      <<encoded::binary, key::binary, size::binary, unquote(key_value_keys.key), name_size::binary, name::binary,
        unquote(key_value_keys.value), value_size::binary, value::binary>>
    end)
  end

  defp put_binary(encoded, _key, nil), do: encoded

  defp put_binary(encoded, key, binary) when is_binary(binary),
    do: <<encoded::binary, key::binary, Varint.encode(byte_size(binary))::binary, binary::binary>>

  defp put_event_time(encoded, _key, time) when time in [nil, 0], do: encoded
  defp put_event_time(encoded, key, time), do: <<encoded::binary, key::binary, Varint.encode(time)::binary>>

  defp put_deliver_at_time(encoded, nil), do: encoded

  # Protobuf encodes a signed integer as the unsigned one with the same 64 bits.
  defp put_deliver_at_time(encoded, time),
    do: <<encoded::binary, unquote(entry_keys.deliver_at_time), Varint.encode(time &&& 0xFFFFFFFFFFFFFFFF)::binary>>

  @doc """
  Decodes the metadata of an entry.

  An entry that is not a batch has no batch count, which protobuf would decode to the field's
  default of 1. It is 0 here.
  """
  @spec decode(binary()) :: {:ok, Binary.MessageMetadata.t()} | :error
  def decode(binary), do: Codec.decode(Binary.MessageMetadata, @no_batch_count <> binary)

  @doc """
  Decodes the metadata of a message in a batch.
  """
  @spec decode_single(binary()) :: {:ok, Binary.SingleMessageMetadata.t()} | :error
  def decode_single(binary), do: Codec.decode(Binary.SingleMessageMetadata, binary)
end
