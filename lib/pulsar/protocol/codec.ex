defmodule Pulsar.Protocol.Codec do
  @moduledoc false

  # protobuf looks up a message's fields one by one every time it encodes or decodes one. For the
  # messages on the send and receive paths, the same descriptions are compiled into functions here.
  # elixir-protobuf/protobuf#449 proposes that for the encoders of every message.

  import Bitwise
  import Protobuf.Wire.Types

  alias Protobuf.DecodeError
  alias Protobuf.Wire
  alias Pulsar.Protocol.Binary.Pulsar.Proto, as: Binary

  @messages [
    Binary.CommandAck,
    Binary.CommandMessage,
    Binary.CommandSend,
    Binary.CommandSendReceipt,
    Binary.EncryptionKeys,
    Binary.KeyValue,
    Binary.MessageIdData,
    Binary.MessageMetadata,
    Binary.SingleMessageMetadata
  ]

  @doc """
  The messages with a compiled codec. `encode/1` and `decode/2` leave any other to protobuf.
  """
  @spec messages() :: [module()]
  def messages, do: @messages

  @doc """
  Encodes a message to the bytes protobuf would.
  """
  @spec encode(struct()) :: binary()
  for module <- @messages do
    %{field_props: props, ordered_tags: tags} = module.__message_props__()
    fields = for tag <- tags, do: Map.fetch!(props, tag)
    variables = for field <- fields, do: {field.name_atom, Macro.var(field.name_atom, __MODULE__)}

    # Each field goes in front of the ones after it, so an absent one leaves nothing behind.
    encoded =
      List.foldr(fields, [], fn %{encoded_fnum: key, name_atom: name, type: type} = field, rest ->
        variable = variables[name]
        absent = [nil, field.default]
        type = Macro.escape(type)

        cond do
          field.repeated? ->
            quote do: encode_repeated(unquote(variable), unquote(key), unquote(type), unquote(rest))

          field.required? ->
            quote do: [unquote(key), encode_value(unquote(type), unquote(variable)) | unquote(rest)]

          true ->
            quote do
              rest = unquote(rest)

              if unquote(variable) in unquote(absent),
                do: rest,
                else: [unquote(key), encode_value(unquote(type), unquote(variable)) | rest]
            end
        end
      end)

    def encode(%unquote(module){unquote_splicing(variables), __unknown_fields__: []} = message) do
      IO.iodata_to_binary(unquote(encoded))
    rescue
      error ->
        # protobuf's own error names the field, but it skips a required message that is missing.
        unquote(module).encode(message)
        reraise error, __STACKTRACE__
    end
  end

  def encode(%module{} = message), do: module.encode(message)

  @doc """
  Encodes the given fields of a `MessageMetadata`, except those that are `nil`.

  Unlike `encode/1`, it writes a field that holds its default. A batch of one needs that, as its
  count is what tells it from a message published on its own.
  """
  @spec encode_metadata(keyword()) :: binary()
  def encode_metadata(fields) do
    IO.iodata_to_binary(for {name, value} when not is_nil(value) <- fields, do: encode_metadata_field(name, value))
  end

  for {_tag, %{repeated?: false} = field} <- Binary.MessageMetadata.__message_props__().field_props do
    key = IO.iodata_to_binary(field.encoded_fnum)

    defp encode_metadata_field(unquote(field.name_atom), value),
      do: [unquote(key), encode_value(unquote(Macro.escape(field.type)), value)]
  end

  defp encode_repeated([], _key, _type, rest), do: rest

  defp encode_repeated([value | values], key, type, rest),
    do: [key, encode_value(type, value) | encode_repeated(values, key, type, rest)]

  defp encode_value(type, n) when type in [:int32, :uint32] and n in 0..0x7FFFFFFF, do: varint(n)
  defp encode_value(type, n) when type in [:int64, :uint64] and n in 0..0x7FFFFFFFFFFFFFFF, do: varint(n)

  defp encode_value(module, %module{} = message) do
    encoded = encode(message)
    [varint(byte_size(encoded)), encoded]
  end

  defp encode_value(:string, string) when is_binary(string) do
    if valid_utf8?(string), do: [varint(byte_size(string)), string], else: Wire.encode(:string, string)
  end

  defp encode_value(type, value), do: Wire.encode(type, value)

  @spec varint(non_neg_integer()) :: binary()
  def varint(n) when n < 128, do: <<n>>
  def varint(n) when n < 16_384, do: <<1::1, n::7, n >>> 7>>
  def varint(n) when n < 2_097_152, do: <<1::1, n::7, 1::1, n >>> 7::7, n >>> 14>>
  def varint(n), do: <<1::1, n::7, varint(n >>> 7)::binary>>

  # The segments that match a varint of each length, and the integer they hold. Matching them in
  # a function head lets decoding continue in the same binary without making a sub-binary.
  varints =
    for length <- 1..10 do
      groups = Macro.generate_arguments(length, __MODULE__)

      segments =
        groups
        |> Enum.with_index(1)
        |> Enum.flat_map(fn {group, position} ->
          continues = if position < length, do: 1, else: 0
          [quote(do: unquote(continues) :: 1), quote(do: unquote(group) :: 7)]
        end)

      integer = List.foldr(groups, 0, &quote(do: unquote(&1) + (unquote(&2) <<< 7)))
      {segments, if(length == 10, do: quote(do: unquote(integer) &&& 0xFFFFFFFFFFFFFFFF), else: integer)}
    end

  @doc """
  Decodes a message of the type of `message`.

  For the types in `messages/0`, a field that is neither repeated nor on the wire keeps its value in
  `message`, and a missing required field raises, except in a message nested in one of its own type.
  The result is otherwise protobuf's, except for encodings that Pulsar does not use: a message field
  sent twice keeps the last value instead of merging them, and groups and keys longer than they need
  to be are rejected.
  """
  @spec decode(binary(), struct()) :: struct()
  # The usual property, with a key and a value under 128 bytes. Every message repeats its own.
  def decode(
        <<1::5, 2::3, 0::1, key_size::7, key::bytes-size(key_size), 2::5, 2::3, 0::1, value_size::7,
          value::bytes-size(value_size)>>,
        %Binary.KeyValue{} = message
      ), do: %{message | key: decode_value(:string, key), value: decode_value(:string, value)}

  for {module, index} <- Enum.with_index(@messages) do
    %{field_props: props, repeated_fields: repeated} = module.__message_props__()
    decode_fields = :"decode_fields_#{index}"
    required = for {_tag, %{required?: true, name_atom: name}} <- props, do: name
    repeated = [:__unknown_fields__ | repeated]

    def decode(binary, %unquote(module){} = message), do: unquote(decode_fields)(binary, message)

    # Most messages end here, with every required field and no repeated ones.
    present = for name <- required, do: {name, Macro.var(name, __MODULE__)}
    empty = for name <- repeated, do: {name, []}
    complete? = for {_name, variable} <- present, do: quote(do: not is_nil(unquote(variable)))

    defp unquote(decode_fields)(<<>>, %{unquote_splicing(present ++ empty)} = message)
         when unquote(Enum.reduce(complete?, &quote(do: unquote(&1) and unquote(&2)))), do: message

    defp unquote(decode_fields)(<<>>, message) do
      check_required(message, unquote(required))
      reverse(message, unquote(repeated))
    end

    # A repeated number may also arrive as one run of values, though Pulsar does not send it so.
    for {_tag, %{repeated?: true, wire_type: wire_varint(), name_atom: name, type: type} = field} <- props do
      <<tag::5, wire_varint()::3, more::binary>> = IO.iodata_to_binary(field.encoded_fnum)
      packed_key = <<tag::5, wire_delimited()::3, more::binary>>

      defp unquote(decode_fields)(<<unquote(packed_key), rest::bits>>, message) do
        {packed, rest} = read_value(wire_delimited(), rest)
        values = decode_packed(packed, unquote(type), message.unquote(name))
        unquote(decode_fields)(rest, %{message | unquote(name) => values})
      end
    end

    for {_tag, field} <- props, {segments, integer} <- varints do
      key = IO.iodata_to_binary(field.encoded_fnum)
      name = field.name_atom

      decoded =
        cond do
          # Only protobuf limits how deep a message can nest in itself.
          field.type == module -> quote do: unquote(module).decode(var!(value))
          field.embedded? -> quote do: decode(var!(value), unquote(Macro.escape(struct(field.type))))
          true -> quote do: decode_value(unquote(Macro.escape(field.type)), var!(value))
        end

      read =
        case field.wire_type do
          wire_varint() ->
            quote do: var!(value) = unquote(integer)

          wire_delimited() ->
            quote do
              size = unquote(integer)
              <<var!(value)::bytes-size(^size), var!(rest)::bits>> = var!(rest)
            end
        end

      if field.repeated? do
        # A run of the same field is added to the message at once, which copies the message once.
        decode_run = :"decode_run_#{index}_#{field.fnum}"

        defp unquote(decode_fields)(<<unquote(key), unquote_splicing(segments), rest::bits>>, message) do
          unquote(read)
          unquote(decode_run)(rest, message, [unquote(decoded)])
        end

        defp unquote(decode_run)(<<unquote(key), unquote_splicing(segments), rest::bits>>, message, values) do
          unquote(read)
          unquote(decode_run)(rest, message, [unquote(decoded) | values])
        end
      else
        defp unquote(decode_fields)(<<unquote(key), unquote_splicing(segments), rest::bits>>, message) do
          unquote(read)
          unquote(decode_fields)(rest, %{message | unquote(name) => unquote(decoded)})
        end
      end
    end

    for {tag, %{repeated?: true, name_atom: name}} <- props do
      defp unquote(:"decode_run_#{index}_#{tag}")(rest, message, values),
        do: unquote(decode_fields)(rest, %{message | unquote(name) => values ++ message.unquote(name)})
    end

    defp unquote(decode_fields)(binary, message) do
      {{tag, _wire_type, _value} = field, rest} = decode_unknown_field(binary)
      if tag in unquote(Map.keys(props)), do: raise(DecodeError, message: "unexpected key for field #{tag}")

      unquote(decode_fields)(rest, %{message | __unknown_fields__: [field | message.__unknown_fields__]})
    end
  end

  def decode(binary, %module{}), do: module.decode(binary)

  defp decode_value(:uint32, n) when n <= 0xFFFFFFFF, do: n
  defp decode_value(:uint64, n), do: n

  defp decode_value(:string, string) do
    if valid_utf8?(string), do: string, else: Wire.decode(:string, string)
  end

  defp decode_value(type, value), do: Wire.decode(type, value)

  # Faster than the `String.valid?/1` that protobuf uses, most of all for short strings.
  defp valid_utf8?(string), do: is_binary(:unicode.characters_to_binary(string))

  defp decode_packed(<<>>, _type, values), do: values

  defp decode_packed(packed, type, values) do
    {value, rest} = read_varint(packed)
    decode_packed(rest, type, [decode_value(type, value) | values])
  end

  defp check_required(message, required) do
    for field <- required, is_nil(Map.fetch!(message, field)) do
      raise DecodeError, message: "missing required field #{field}"
    end
  end

  # Decoding prepends to repeated fields.
  defp reverse(message, []), do: message

  defp reverse(message, [field | rest]) do
    case message do
      %{^field => [_, _ | _] = values} -> reverse(%{message | field => Enum.reverse(values)}, rest)
      _at_most_one -> reverse(message, rest)
    end
  end

  defp decode_unknown_field(binary) do
    with {key, rest} when key >>> 3 > 0 <- read_varint(binary),
         {value, rest} <- read_value(key &&& 7, rest) do
      {{key >>> 3, key &&& 7, value}, rest}
    else
      _invalid -> raise DecodeError, message: "cannot decode binary data"
    end
  end

  defp read_value(wire_varint(), binary), do: read_varint(binary)
  defp read_value(wire_64bits(), <<value::bytes-8, rest::bits>>), do: {value, rest}
  defp read_value(wire_32bits(), <<value::bytes-4, rest::bits>>), do: {value, rest}

  defp read_value(wire_delimited(), binary) do
    with {size, rest} <- read_varint(binary),
         <<value::bytes-size(^size), rest::bits>> <- rest,
         do: {value, rest}
  end

  defp read_value(_wire_type, _binary), do: :error

  @spec read_varint(binary()) :: {non_neg_integer(), binary()} | :error
  for {segments, integer} <- varints do
    def read_varint(<<unquote_splicing(segments), rest::bits>>), do: {unquote(integer), rest}
  end

  def read_varint(_binary), do: :error
end
