defmodule Pulsar.Protocol do
  # https://pulsar.apache.org/docs/next/developing-binary-protocol/#framing
  @moduledoc false

  alias Protobuf.Wire.Varint
  alias Pulsar.Protocol.Binary.Pulsar.Proto, as: Binary

  # A command's field in the BaseCommand oneof carries the same protobuf tag as
  # its entry in the BaseCommand.Type enum, so both directions of the mapping
  # come from the generated schema. Pairing by tag also covers the camelCase
  # fields (:authChallenge, :reachedEndOfTopic, ...), which cannot be derived
  # from the type name.
  @type_by_tag Map.new(Binary.BaseCommand.Type.__message_props__().field_props, fn {tag, props} ->
                 {tag, props.name_atom}
               end)

  @oneof_by_tag Map.new(Binary.BaseCommand.__message_props__().field_props, fn {tag, props} ->
                  {tag, props}
                end)

  @field_by_type (for {tag, type} <- @type_by_tag, into: %{} do
                    {type, Map.fetch!(@oneof_by_tag, tag).name_atom}
                  end)

  # What a BaseCommand holding a command puts on the wire before the command's length.
  @envelope_by_module (for {tag, type} <- @type_by_tag, into: %{} do
                         field = Map.fetch!(@oneof_by_tag, tag)
                         encoded_type = Binary.BaseCommand.encode(%Binary.BaseCommand{type: type})
                         {field.type, encoded_type <> IO.iodata_to_binary(field.encoded_fnum)}
                       end)

  @typedoc """
  Bytes read from a connection that do not yet amount to a whole frame.

  Packets are held apart until they add up to one, so that reassembling a frame
  spanning many packets copies it once rather than once per packet.
  """
  @type buffer :: {binary(), iodata(), non_neg_integer()} | binary()

  @default_max_frame_size 5 * 1024 * 1024 + 10 * 1024

  @doc """
  The largest frame accepted by default, in bytes: Pulsar's 5 MiB `maxMessageSize` plus
  room for the headers that wrap a message.
  """
  @spec default_max_frame_size() :: pos_integer()
  def default_max_frame_size, do: @default_max_frame_size

  @magic_crc32c 0x0E01
  @magic_broker_entry_metadata 0x0E02

  # protobuf-elixir omits optional proto2 scalars set to their declared default. A one-message
  # batch still needs field 11 on the wire so consumers can distinguish it from a plain message.
  @one_message_batch_marker <<11::5, 0::3, 1>>
  @no_batch_count <<11::5, 0::3, 0>>

  # Protobuf does not enforce proto2 required fields when decoding, so an absent
  # one arrives as nil rather than an error. The structs it decodes from a frame, and
  # every type nested in them, are checked against this, which holds their required
  # fields and the fields that nest a message. Walking the schema keeps the check
  # complete as the protocol grows.
  @checked_fields (
                    collect = fn
                      _collect, [], acc ->
                        acc

                      collect, [module | rest], acc when is_map_key(acc, module) ->
                        collect.(collect, rest, acc)

                      collect, [module | rest], acc ->
                        %{field_props: field_props, oneof: oneofs} = module.__message_props__()
                        props = Map.values(field_props)
                        oneof_names = Map.new(oneofs, fn {name, index} -> {index, name} end)
                        required = for %{required?: true, name_atom: name} <- props, do: name
                        nested = for %{embedded?: true} = prop <- props, do: oneof_names[prop.oneof] || prop.name_atom
                        types = for %{embedded?: true, type: type} <- props, do: type

                        collect.(collect, types ++ rest, Map.put(acc, module, {required, Enum.uniq(nested)}))
                    end

                    collect.(
                      collect,
                      [
                        Binary.BaseCommand,
                        Binary.BrokerEntryMetadata,
                        Binary.MessageMetadata,
                        Binary.SingleMessageMetadata
                      ],
                      %{}
                    )
                  )

  @doc """
  Decodes the metadata of one message in a batch.
  """
  @spec decode_single_metadata(binary()) ::
          {:ok, Binary.SingleMessageMetadata.t()} | {:error, :malformed_single_message_metadata}
  def decode_single_metadata(binary),
    do: decode_protobuf(Binary.SingleMessageMetadata, binary, :malformed_single_message_metadata)

  @doc """
  The highest protocol version the vendored schema declares.
  """
  @spec latest_version() :: pos_integer()
  def latest_version do
    %Binary.ProtocolVersion{}
    |> Map.keys()
    |> Enum.map(&Atom.to_string(&1))
    |> Enum.reduce([], fn
      <<"v", version::binary>>, acc -> [String.to_integer(version) | acc]
      _, acc -> acc
    end)
    |> Enum.sort()
    |> Enum.at(-1)
  end

  @max_retained_ratio 16

  @spec large_parent?(binary()) :: boolean()
  def large_parent?(bytes), do: :binary.referenced_byte_size(bytes) > @max_retained_ratio * byte_size(bytes)

  @spec detach(binary()) :: binary()
  def detach(bytes), do: if(large_parent?(bytes), do: :binary.copy(bytes), else: bytes)

  @doc """
  Frames a command for the wire.

  A `CommandSend` also carries message metadata and a payload, which are framed
  after the command and covered by a CRC32C checksum.
  """
  @spec encode(struct()) :: binary()
  def encode(command) do
    command = encode_base_command(command)
    <<4 + byte_size(command)::32, byte_size(command)::32, command::binary>>
  end

  @spec encode(struct(), struct(), iodata()) :: iodata()
  def encode(command_send, message_metadata, payload), do: encode_message(command_send, message_metadata, payload, false)

  @spec encode_batch(struct(), struct(), iodata()) :: iodata()
  def encode_batch(command_send, message_metadata, payload),
    do: encode_message(command_send, message_metadata, payload, true)

  defp encode_message(command_send, message_metadata, payload, batch?) do
    command = encode_base_command(command_send)
    metadata = encode_message_metadata(message_metadata, batch?)
    metadata_size = byte_size(metadata)
    checksummed = [<<metadata_size::32>>, metadata, payload]
    checksum = :crc32cer.nif_iolist(checksummed)
    total_size = 4 + byte_size(command) + 6 + IO.iodata_length(checksummed)

    header =
      <<total_size::32, byte_size(command)::32, command::binary, @magic_crc32c::16, checksum::32, metadata_size::32,
        metadata::binary>>

    [header, payload]
  end

  # BaseCommand.encode/1 produces the same bytes, but checks a field for every command in the
  # protocol.
  defp encode_base_command(%module{} = command) do
    encoded = module.encode(command)

    <<Map.fetch!(@envelope_by_module, module)::binary, Varint.encode(byte_size(encoded))::binary, encoded::binary>>
  end

  defp encode_message_metadata(%Binary.MessageMetadata{num_messages_in_batch: 1} = metadata, true),
    do: Binary.MessageMetadata.encode(metadata) <> @one_message_batch_marker

  defp encode_message_metadata(metadata, _batch?), do: Binary.MessageMetadata.encode(metadata)

  @doc """
  Splits a stream of bytes into complete frames and decodes them.

  Frames are length-prefixed, so reassembling one that spans TCP packets needs
  no state beyond the leftover bytes returned alongside the commands.

  Halts at the first frame it cannot locate the end of, or that does not decode,
  since the caller must then discard the connection. A `MESSAGE` frame is returned
  as its command and the bytes that follow it, `{command, rest}`, for the consumer
  it names to finish with `decode_message/2`, so only its command must decode here.
  Every other frame is decoded in full.

  A frame claiming more than `max_frame_size` bytes is rejected on its length
  prefix alone, before its bytes are waited for, so a desynced or absurd length
  cannot buffer without bound. It defaults to `default_max_frame_size/0`;
  `Pulsar.Broker` passes the limit of the client it belongs to, since each client
  may face a cluster with its own `maxMessageSize`.
  """
  @spec decode_stream(buffer(), binary(), pos_integer()) ::
          {:ok, [term()], buffer()} | {:error, term()}
  def decode_stream(buffer, data, max_frame_size \\ default_max_frame_size())

  def decode_stream(head, data, max_frame_size) when is_binary(head) do
    decode_stream({head, [], 0}, data, max_frame_size)
  end

  def decode_stream({head, pending, pending_size}, data, max_frame_size) do
    parse(head, [pending, data], pending_size + byte_size(data), [], max_frame_size)
  end

  # Too little to read a length prefix. The head is at most three bytes here, so
  # merging it with what is pending costs nothing.
  defp parse(head, pending, pending_size, commands, max_frame_size) when byte_size(head) < 4 and pending_size > 0 do
    parse(merge(head, pending), [], 0, commands, max_frame_size)
  end

  defp parse(<<total_size::32, _rest::binary>>, _pending, _pending_size, _commands, max_frame_size)
       when total_size + 4 > max_frame_size do
    {:error, {:frame_too_large, total_size + 4}}
  end

  defp parse(<<total_size::32, rest::binary>> = head, pending, pending_size, commands, max_frame_size)
       when byte_size(rest) >= total_size do
    frame_size = total_size + 4
    <<frame::bytes-size(^frame_size), tail::binary>> = head

    with {:ok, command} <- decode_frame(frame) do
      parse(tail, pending, pending_size, [command | commands], max_frame_size)
    end
  end

  # The packets held back add up to a whole frame, so this is the one point at
  # which flattening them buys something.
  defp parse(<<total_size::32, _rest::binary>> = head, pending, pending_size, commands, max_frame_size)
       when byte_size(head) + pending_size >= total_size + 4 do
    parse(merge(head, pending), [], 0, commands, max_frame_size)
  end

  defp parse(head, pending, pending_size, commands, _max_frame_size) do
    {:ok, Enum.reverse(commands), {head, pending, pending_size}}
  end

  defp merge(head, pending), do: :erlang.iolist_to_binary([head | pending])

  defp decode_frame(<<_total_size::32, size::32, command::bytes-size(size), rest::binary>>) do
    case decode_command(command) do
      {:ok, %Binary.CommandMessage{} = message} -> {:ok, {message, rest}}
      {:ok, command} -> decode_sections(command, rest)
      {:error, _reason} = error -> error
    end
  end

  defp decode_frame(_frame), do: {:error, :malformed_frame}

  @doc """
  Decodes a single complete frame.

  A frame carries a command, optionally followed by broker entry metadata, a
  CRC32C checksum, and the message metadata and payload. Both optional sections
  are recognised by their leading magic number.

  Never raises: frames come from the network, and a raise here would take the
  connection down along with its consumers and producers.

  A frame whose contents cannot be trusted, but whose command says which consumer
  it was headed for, is returned as `{:invalid, command, bytes, validation_error}`
  so the consumer can hand it to its callback and acknowledge it. `{:error, _}` is
  reserved for frames that leave the stream unusable.
  """
  @spec decode(binary()) ::
          {:ok, term()} | {:invalid, struct(), binary(), atom()} | {:error, term()}
  def decode(frame) do
    case decode_frame(frame) do
      {:ok, {%Binary.CommandMessage{} = command, rest}} -> decode_message(command, rest)
      result -> result
    end
  end

  @doc """
  Decodes what follows the command of a `MESSAGE` frame, as `decode_stream/3` returns it.

  Returns what `decode/1` returns for the whole frame: `{:ok, {command, metadata, payload,
  broker_metadata}}`, or `{:invalid, command, bytes, validation_error}` for contents that
  cannot be trusted. Never raises.
  """
  @spec decode_message(Binary.CommandMessage.t(), binary()) ::
          {:ok, {Binary.CommandMessage.t(), Binary.MessageMetadata.t(), binary(), Binary.BrokerEntryMetadata.t() | nil}}
          | {:invalid, Binary.CommandMessage.t(), binary(), atom()}
  def decode_message(%Binary.CommandMessage{} = command, rest), do: decode_sections(command, rest)

  # Every other command is complete on its own, but a MESSAGE is an envelope: one
  # that stops at the command has lost what it was carrying.
  defp decode_sections(%Binary.CommandMessage{} = command, <<>>), do: {:invalid, command, <<>>, :malformed_frame}
  defp decode_sections(command, <<>>), do: {:ok, command}

  defp decode_sections(
         command,
         <<@magic_broker_entry_metadata::16, size::32, broker_metadata::bytes-size(size), rest::binary>>
       ) do
    decode_checksummed(command, rest, broker_metadata)
  end

  defp decode_sections(command, rest), do: decode_checksummed(command, rest, nil)

  # The checksummed region is everything following the checksum field, which is
  # also exactly the metadata size, metadata and payload. The broker entry
  # metadata lies outside it, so it is left undecoded until the checksum passes.
  defp decode_checksummed(command, <<@magic_crc32c::16, checksum::32, checksummed::binary>>, broker_metadata) do
    if :crc32cer.nif(checksummed) == checksum do
      decode_message_parts(command, checksummed, broker_metadata)
    else
      invalid(command, payload_of(checksummed), :checksum_mismatch)
    end
  end

  # No magic number, so no checksum to verify against.
  defp decode_checksummed(command, rest, broker_metadata) do
    decode_message_parts(command, rest, broker_metadata)
  end

  defp decode_message_parts(
         command,
         <<metadata_size::32, metadata::bytes-size(metadata_size), payload::binary>>,
         broker_metadata
       ) do
    case {decode_message_metadata(metadata), decode_broker_entry_metadata(broker_metadata)} do
      {{:ok, decoded_metadata}, {:ok, broker_entry_metadata}} ->
        {:ok, {command, decoded_metadata, payload, broker_entry_metadata}}

      {{:error, reason}, _} ->
        invalid(command, payload, reason)

      {_, {:error, reason}} ->
        invalid(command, payload, reason)
    end
  end

  defp decode_message_parts(command, bytes, _broker_metadata), do: invalid(command, bytes, :malformed_frame)

  # A failed checksum says the contents are wrong, not that the framing is, so the
  # payload can still be picked out of them. Where even that does not hold, the
  # whole unverified region is the best on offer.
  defp payload_of(<<metadata_size::32, _metadata::bytes-size(metadata_size), payload::binary>>), do: payload
  defp payload_of(bytes), do: bytes

  # The command region is never covered by the checksum, so a MESSAGE still names the
  # consumer even when nothing after it can be trusted.
  defp invalid(%Binary.CommandMessage{} = command, bytes, reason), do: {:invalid, command, bytes, reason}
  defp invalid(_command, _bytes, reason), do: {:error, reason}

  # BaseCommand.decode/1 would do, but takes longer to find the command.
  for module <- [Binary.CommandMessage, Binary.CommandSendReceipt] do
    defp decode_command(<<unquote(Map.fetch!(@envelope_by_module, module)), size, command::bytes-size(size)>>)
         when size < 128, do: decode_protobuf(unquote(module), command, :malformed_command)
  end

  defp decode_command(binary), do: decode_base_command(binary)

  defp decode_base_command(binary) do
    with {:ok, base_command} <- decode_protobuf(Binary.BaseCommand, binary, :malformed_command),
         do: command_from_type(base_command)
  end

  defp decode_broker_entry_metadata(nil), do: {:ok, nil}

  defp decode_broker_entry_metadata(binary),
    do: decode_protobuf(Binary.BrokerEntryMetadata, binary, :malformed_broker_entry_metadata)

  # A plain message has no batch count, which protobuf would decode to the field's default of 1.
  # The last value of a field wins, so a count of 0 before the others stands in for a missing one.
  defp decode_message_metadata(binary),
    do: decode_protobuf(Binary.MessageMetadata, @no_batch_count <> binary, :malformed_message_metadata)

  defp decode_protobuf(module, binary, reason) do
    decoded = module.decode(binary)

    if missing_required?(decoded), do: {:error, reason}, else: {:ok, decoded}
  rescue
    _exception -> {:error, reason}
  end

  defp missing_required?(%module{} = message) do
    {required, nested} = Map.fetch!(@checked_fields, module)

    Enum.any?(required, &is_nil(Map.fetch!(message, &1))) or
      Enum.any?(nested, &missing_required?(Map.fetch!(message, &1)))
  end

  defp missing_required?(messages) when is_list(messages), do: Enum.any?(messages, &missing_required?/1)
  defp missing_required?({_oneof_field, value}), do: missing_required?(value)
  defp missing_required?(_value), do: false

  # An unknown type is not an error to protobuf: it keeps the raw integer.
  defp command_from_type(%Binary.BaseCommand{type: type} = base_command) do
    case Map.fetch(@field_by_type, type) do
      {:ok, field_name} -> command_from_field(Map.fetch!(base_command, field_name))
      :error -> {:error, {:unsupported_command_type, type}}
    end
  end

  defp command_from_field(nil), do: {:error, :malformed_command}
  defp command_from_field(command), do: {:ok, command}

  @doc """
  The metadata that marks a segment worker's producer or subscription on `topic` as V5-managed.

  The broker refuses to migrate a regular topic while a producer or consumer without it is
  attached, as it would any client that knows nothing of scalable topics. Only a legacy segment,
  a `persistent://` topic, needs it.
  """
  @spec managed_metadata(String.t()) :: [Binary.KeyValue.t()]
  def managed_metadata("persistent://" <> _), do: [%Binary.KeyValue{key: "__pulsar.v5.managed", value: "true"}]
  def managed_metadata(_topic), do: []

  @spec to_key_value_list(map() | nil) :: [Binary.KeyValue.t()]
  def to_key_value_list(nil), do: []

  def to_key_value_list(props) when is_map(props) do
    Enum.map(props, fn {k, v} -> %Binary.KeyValue{key: to_string(k), value: to_string(v)} end)
  end

  @subscription_types %{
    exclusive: :Exclusive,
    shared: :Shared,
    failover: :Failover,
    key_shared: :Key_Shared
  }

  @access_modes %{
    shared: :Shared,
    exclusive: :Exclusive,
    wait_for_exclusive: :WaitForExclusive,
    exclusive_with_fencing: :ExclusiveWithFencing
  }

  @compressions %{none: :NONE, lz4: :LZ4, zlib: :ZLIB, zstd: :ZSTD, snappy: :SNAPPY}

  @ack_types %{individual: :Individual, cumulative: :Cumulative}

  @doc """
  Translates a `:subscription_type` option to the wire's subscription type.
  """
  @spec to_subscription_type(atom()) :: atom()
  def to_subscription_type(subscription_type), do: Map.fetch!(@subscription_types, subscription_type)

  @doc """
  Translates an `:access_mode` option to the wire's producer access mode.
  """
  @spec to_producer_access_mode(atom()) :: atom()
  def to_producer_access_mode(access_mode), do: Map.fetch!(@access_modes, access_mode)

  @doc """
  Translates a `:compression` option to the wire's compression type.
  """
  @spec to_compression(atom()) :: atom()
  def to_compression(compression), do: Map.fetch!(@compressions, compression)

  @doc """
  Translates an `:ack_type` option to the wire's ack type.
  """
  @spec to_ack_type(atom()) :: atom()
  def to_ack_type(ack_type), do: Map.fetch!(@ack_types, ack_type)
end
