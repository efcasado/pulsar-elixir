defmodule Pulsar.Consumer.Decoder do
  @moduledoc false

  # Turns what a broker delivers into Pulsar.Message structs: decoding what follows a message's
  # command, decompression, batch framing and chunk reassembly. It runs in the consumer worker
  # that received the delivery. A chunked message evicted or expired before it completes comes
  # back to that process as a {:broker_message, delivery}, so the worker delivers it like any
  # other.

  alias Pulsar.Consumer.Ack
  alias Pulsar.Consumer.ChunkedMessageContext
  alias Pulsar.Protocol
  alias Pulsar.Protocol.Binary.Pulsar.Proto, as: Binary

  require Logger

  # Message.validation_error is client-level. CommandAck accepts Pulsar's narrower enum,
  # so only reasons with a deliberate mapping are sent over the wire.
  @wire_validation_errors %{
    checksum_mismatch: :ChecksumMismatch,
    malformed_frame: :ChecksumMismatch,
    malformed_message_metadata: :ChecksumMismatch,
    malformed_broker_entry_metadata: :ChecksumMismatch,
    decompression_failed: :DecompressionError,
    uncompressed_size_corruption: :UncompressedSizeCorruption,
    batch_deserialization_failed: :BatchDeSerializeError
  }

  @type chunks :: %{optional(String.t()) => ChunkedMessageContext.t()}

  @doc """
  Decodes one broker delivery, given the chunked messages still being reassembled.

  `telemetry_metadata` builds the metadata of the events it reports. It is called only when an
  event is reported, which keeps an ordinary delivery from paying for it.

  Returns the messages to deliver, the ids of batch messages that are not delivered but still
  count towards their entry, the flow permits the delivery consumed, and the updated chunks.
  """
  @spec decode(term(), chunks(), pos_integer(), (-> map())) ::
          {[Pulsar.Message.t()], [Binary.MessageIdData.t()], non_neg_integer(), chunks()}
  def decode({%Binary.CommandMessage{} = command, rest}, chunks, max_pending, telemetry_metadata) do
    decoder = %{chunks: chunks, max_pending: max_pending, metadata: telemetry_metadata}
    decode_entry(decoder, Protocol.decode_message(command, rest))
  end

  def decode(
        %Pulsar.Message{validation_error: :incomplete_chunked_message} = message,
        chunks,
        _max_pending,
        telemetry_metadata
      ) do
    report_invalid_message(telemetry_metadata.(), message.validation_error, message.chunk_metadata.error)
    # The received chunks spent their permits on arrival.
    {[message], [], 0, chunks}
  end

  defp decode_entry(decoder, {:invalid, command, bytes, validation_error}) do
    Logger.warning("Message for consumer #{command.consumer_id} failed validation: #{validation_error}")
    report_invalid_message(decoder.metadata.(), validation_error)
    message = build_invalid_message(command, bytes, validation_error)
    {[message], [], entry_permits(command, Pulsar.Message.num_broker_messages(message)), decoder.chunks}
  end

  # A chunk is a slice of the compressed message. Reassemble before decompressing.
  defp decode_entry(decoder, {:ok, {_, %{uuid: uuid, chunk_id: id} = metadata, _, _} = entry})
       when is_binary(uuid) and is_integer(id) do
    :telemetry.execute(
      [:pulsar, :consumer, :chunk, :received],
      %{chunk_id: id, num_chunks: metadata.num_chunks_from_msg},
      Map.put(decoder.metadata.(), :uuid, uuid)
    )

    {ctx, chunks} =
      case decoder.chunks do
        %{^uuid => ctx} ->
          {ChunkedMessageContext.add_chunk(ctx, entry), decoder.chunks}

        _ ->
          chunks = make_room(decoder)
          {ChunkedMessageContext.new(entry), chunks}
      end

    if ChunkedMessageContext.complete?(ctx) do
      message = complete_chunked_message(decoder, ctx, metadata.num_chunks_from_msg)
      {[message], [], 1, Map.delete(chunks, uuid)}
    else
      {[], [], 1, Map.put(chunks, uuid, ctx)}
    end
  end

  defp decode_entry(decoder, {:ok, {command, metadata, payload, broker_metadata}}) do
    {msgs, skipped_ids} = build_messages_from_entry(command, metadata, payload, broker_metadata, decoder)
    # Even a batch delivered as one invalid message spent the whole batch's permits.
    count = max(metadata.num_messages_in_batch, 1)
    {msgs, skipped_ids, entry_permits(command, count), decoder.chunks}
  end

  @doc """
  Gives up on chunked messages incomplete after `expire_after` milliseconds.
  """
  @spec expire(chunks(), non_neg_integer(), (-> map())) :: chunks()
  def expire(chunks, expire_after, telemetry_metadata) do
    now = System.monotonic_time(:millisecond)
    {expired, remaining} = Enum.split_with(chunks, fn {_uuid, ctx} -> now - ctx.created_at > expire_after end)

    if expired != [] do
      Logger.warning("Cleaning up #{length(expired)} expired chunked message(s)")
    end

    Enum.each(expired, fn {uuid, ctx} ->
      :telemetry.execute(
        [:pulsar, :consumer, :chunk, :expired],
        %{
          age_ms: ChunkedMessageContext.age_ms(ctx),
          received_chunks: map_size(ctx.chunks),
          num_chunks: ctx.num_chunks_from_msg
        },
        Map.merge(telemetry_metadata.(), %{uuid: uuid, reason: :expired})
      )

      deliver_incomplete(ctx, :expired)
    end)

    Map.new(remaining)
  end

  # The broker charges a partly acknowledged entry only for the messages its ack_set still marks
  # outstanding.
  defp entry_permits(%{ack_set: ack_set}, count) when ack_set in [nil, []], do: count

  defp entry_permits(%{ack_set: ack_set}, _count) do
    for word <- ack_set, <<(bit::1 <- <<word::64>>)>>, reduce: 0 do
      owed -> owed + bit
    end
  end

  defp maybe_uncompress(%Binary.MessageMetadata{compression: compression}, payload) when compression in [nil, :NONE],
    do: {:ok, payload}

  # The declared size is the ceiling every codec decodes against, as in the Java client.
  defp maybe_uncompress(%Binary.MessageMetadata{} = metadata, compressed_payload) do
    case uncompress(metadata, compressed_payload) do
      {:ok, payload} -> verify_uncompressed_size(payload, metadata.uncompressed_size || 0)
      error -> error
    end
  end

  defp uncompress(%Binary.MessageMetadata{compression: :ZLIB} = metadata, compressed_payload) do
    stream = :zlib.open()

    try do
      :zlib.inflateInit(stream)
      inflate_bounded(stream, compressed_payload, metadata.uncompressed_size || 0, [], 0)
    catch
      :error, :data_error -> {:error, :data_error}
    after
      :zlib.close(stream)
    end
  end

  defp uncompress(%Binary.MessageMetadata{compression: :LZ4} = metadata, compressed_payload) do
    NimbleLZ4.decompress(compressed_payload, metadata.uncompressed_size || 0)
  end

  defp uncompress(%Binary.MessageMetadata{compression: :ZSTD} = metadata, compressed_payload) do
    {:ok, context} = :zstd.context(:decompress)

    try do
      decompress_bounded(context, compressed_payload, metadata.uncompressed_size || 0, [], 0)
    catch
      :error, {:zstd_error, _} = reason -> {:error, reason}
    after
      :zstd.close(context)
    end
  end

  defp uncompress(%Binary.MessageMetadata{compression: :SNAPPY} = metadata, compressed_payload) do
    limit = metadata.uncompressed_size || 0

    case :snappyer.uncompressed_length(compressed_payload) do
      {:ok, size} when size > limit -> {:error, {:uncompressed_size_over_limit, limit}}
      {:ok, _size} -> :snappyer.decompress(compressed_payload)
      {:error, reason} -> {:error, reason}
    end
  end

  # Protobuf preserves unknown enum values as integers.
  defp uncompress(%Binary.MessageMetadata{compression: compression}, _compressed_payload) do
    {:error, {:unsupported_compression, compression}}
  end

  defp inflate_bounded(stream, input, limit, acc, produced) do
    case :zlib.safeInflate(stream, input) do
      {:continue, output} ->
        case collect_bounded(output, limit, acc, produced) do
          {:ok, acc, produced} -> inflate_bounded(stream, [], limit, acc, produced)
          error -> error
        end

      {:finished, output} ->
        case collect_bounded(output, limit, acc, produced) do
          {:ok, acc, _produced} ->
            :ok = :zlib.inflateEnd(stream)
            {:ok, acc |> Enum.reverse() |> IO.iodata_to_binary()}

          error ->
            error
        end

      {:need_dictionary, _adler, _output} ->
        {:error, :zlib_dictionary_required}
    end
  end

  defp decompress_bounded(context, input, limit, acc, produced) do
    case :zstd.stream(context, input) do
      {:continue, remainder, output} ->
        case collect_bounded(output, limit, acc, produced) do
          {:ok, acc, produced} -> decompress_bounded(context, remainder, limit, acc, produced)
          error -> error
        end

      {:continue, output} ->
        case collect_bounded(output, limit, acc, produced) do
          {:ok, acc, _produced} -> {:ok, acc |> Enum.reverse() |> IO.iodata_to_binary()}
          error -> error
        end
    end
  end

  defp collect_bounded(output, limit, acc, produced) do
    produced = produced + IO.iodata_length(output)

    if produced > limit do
      {:error, {:uncompressed_size_over_limit, limit}}
    else
      {:ok, [output | acc], produced}
    end
  end

  defp uncompress_assembled(ctx, payload, metadatas) do
    first = Enum.find(metadatas, &(&1.chunk_id == 0))
    total = ctx.total_chunk_msg_size

    cond do
      # Out-of-range chunk ids can fill the context without chunk zero ever arriving.
      is_nil(first) ->
        {:error, :missing_first_chunk}

      total not in [0, nil] and byte_size(payload) != total ->
        {:error, {:total_chunk_msg_size_mismatch, expected: total, actual: byte_size(payload)}}

      first.compression not in [nil, :NONE] and ctx.num_chunks_from_msg > 1 and
          independently_compressed_chunks?(ctx, metadatas) ->
        {:error, :unsupported_chunk_framing}

      true ->
        maybe_uncompress(first, payload)
    end
  end

  defp independently_compressed_chunks?(ctx, metadatas) do
    Enum.all?(0..(ctx.num_chunks_from_msg - 1), fn id ->
      with %Binary.MessageMetadata{} = metadata <- Enum.find(metadatas, &(&1.chunk_id == id)),
           {:ok, _} <- maybe_uncompress(metadata, Map.fetch!(ctx.chunks, id)) do
        true
      else
        _ -> false
      end
    end)
  end

  # A payload the codec accepted is only whole if it is the size the producer recorded
  # before compressing.
  defp verify_uncompressed_size(payload, size) when byte_size(payload) == size, do: {:ok, payload}

  defp verify_uncompressed_size(payload, size) do
    {:error, {:uncompressed_size_mismatch, expected: size, actual: byte_size(payload)}}
  end

  @spec wire_validation_error(Pulsar.Message.t()) :: atom() | nil
  def wire_validation_error(%Pulsar.Message{validation_error: error}), do: @wire_validation_errors[error]

  # A chunk's uuid lives in the metadata that failed validation, so a corrupt chunk
  # cannot be tied back to its siblings; those expire as an incomplete message.
  defp build_invalid_message(command, bytes, validation_error, metadata \\ nil, broker_metadata \\ nil) do
    %Pulsar.Message{
      payload: bytes,
      message_id: command.message_id,
      chunk_metadata: nil,
      validation_error: validation_error,
      raw: %{command: command, metadata: metadata, single_metadata: nil, broker_metadata: broker_metadata}
    }
  end

  defp build_messages_from_entry(command, metadata, payload, broker_metadata, decoder) do
    case maybe_uncompress(metadata, payload) do
      {:ok, uncompressed} ->
        case unwrap_messages(command, metadata, broker_metadata, uncompressed) do
          {_messages, _skipped} = result ->
            result

          :error ->
            report_invalid_message(decoder.metadata.(), :batch_deserialization_failed)

            {[
               build_invalid_message(
                 command,
                 uncompressed,
                 :batch_deserialization_failed,
                 metadata,
                 broker_metadata
               )
             ], []}
        end

      {:error, reason} ->
        validation_error = report_unreadable_payload(decoder, reason)

        {[
           build_invalid_message(
             command,
             payload,
             validation_error,
             metadata,
             broker_metadata
           )
         ], []}
    end
  end

  defp report_unreadable_payload(decoder, reason) do
    {validation_error, decompression_reason} =
      case reason do
        {:uncompressed_size_mismatch, _} ->
          {:uncompressed_size_corruption, :uncompressed_size_mismatch}

        {:total_chunk_msg_size_mismatch, _} ->
          {:uncompressed_size_corruption, :total_chunk_msg_size_mismatch}

        :missing_first_chunk ->
          {:uncompressed_size_corruption, :missing_first_chunk}

        {:uncompressed_size_over_limit, _} ->
          {:uncompressed_size_corruption, :uncompressed_size_over_limit}

        {:unsupported_compression, _} ->
          {:decompression_failed, :unsupported_compression}

        :unsupported_chunk_framing ->
          {:decompression_failed, :unsupported_chunk_framing}

        _ ->
          {:decompression_failed, :decompression_error}
      end

    :telemetry.execute(
      [:pulsar, :consumer, :message, :invalid],
      %{count: 1},
      Map.merge(decoder.metadata.(), %{
        reason: validation_error,
        decompression_reason: decompression_reason,
        detail: reason
      })
    )

    validation_error
  end

  defp report_invalid_message(metadata, reason, detail \\ nil) do
    :telemetry.execute(
      [:pulsar, :consumer, :message, :invalid],
      %{count: 1},
      Map.merge(metadata, %{reason: reason, decompression_reason: nil, detail: detail})
    )
  end

  defp build_message_from_chunk(chunk_metadata, payload, validation_error) do
    %Pulsar.Message{
      payload: payload,
      message_id: chunk_metadata.message_ids,
      chunk_metadata: chunk_metadata,
      validation_error: validation_error,
      raw: %{
        command: chunk_metadata.commands,
        metadata: chunk_metadata.metadatas,
        single_metadata: [],
        broker_metadata: chunk_metadata.broker_metadatas
      }
    }
  end

  defp unwrap_messages(command, metadata, broker_metadata, payload) do
    # A cumulative ack starts from the broker's set of outstanding batch indexes.
    id = %{command.message_id | ack_set: command.ack_set}
    raw = %{command: command, metadata: metadata, single_metadata: nil, broker_metadata: broker_metadata}
    count = metadata.num_messages_in_batch

    if count > 0 do
      batch = %{id: %{id | batch_size: count}, raw: raw, outstanding: Ack.outstanding(command.ack_set)}
      parse_batch_messages(payload, batch, 0, [], [])
    else
      {[%Pulsar.Message{payload: payload, message_id: id, raw: raw}], []}
    end
  end

  defp parse_batch_messages(<<>>, %{id: %{batch_size: count}}, count, messages, skipped),
    do: {Enum.reverse(messages), Enum.reverse(skipped)}

  # Redelivery includes already acknowledged messages, and compaction leaves holes. Both still
  # count towards the entry, so keep their ids and the original indexes of the messages we deliver.
  defp parse_batch_messages(<<size::32, metadata::bytes-size(size), data::binary>>, batch, index, messages, skipped)
       when index < batch.id.batch_size do
    with %{payload_size: payload_size} = single <- decode_single_metadata(metadata),
         <<payload::bytes-size(^payload_size), rest::binary>> <- data do
      id = %{batch.id | batch_index: index}

      if single.compacted_out == true or not Ack.deliverable?(batch.outstanding, index) do
        parse_batch_messages(rest, batch, index + 1, messages, [id | skipped])
      else
        message = %Pulsar.Message{payload: payload, message_id: id, raw: %{batch.raw | single_metadata: single}}
        parse_batch_messages(rest, batch, index + 1, [message | messages], skipped)
      end
    else
      _ -> :error
    end
  end

  defp parse_batch_messages(_payload, _batch, _index, _messages, _skipped), do: :error

  defp decode_single_metadata(metadata) do
    Protocol.decode_single_message_metadata(metadata)
  rescue
    _ -> :error
  end

  defp complete_chunked_message(decoder, ctx, num_chunks) do
    {assembled, metadata} = ChunkedMessageContext.assemble(ctx)

    {payload, validation_error} =
      case uncompress_assembled(ctx, assembled, metadata.metadatas) do
        {:ok, payload} -> {payload, nil}
        {:error, reason} -> {assembled, report_unreadable_payload(decoder, reason)}
      end

    :telemetry.execute(
      [:pulsar, :consumer, :chunk, :complete],
      %{num_chunks: ctx.num_chunks_from_msg, total_size: byte_size(payload), age_ms: ChunkedMessageContext.age_ms(ctx)},
      Map.merge(decoder.metadata.(), %{uuid: ctx.uuid, validation_error: validation_error})
    )

    metadata = Map.merge(metadata, %{complete: true, num_chunks: num_chunks})
    build_message_from_chunk(metadata, payload, validation_error)
  end

  defp make_room(%{chunks: chunks, max_pending: limit}) when map_size(chunks) < limit, do: chunks

  defp make_room(decoder) do
    {uuid, ctx} = Enum.min_by(decoder.chunks, fn {_uuid, ctx} -> ctx.created_at end)
    Logger.warning("Chunk queue full (#{decoder.max_pending}), evicting oldest chunked message #{uuid}")

    :telemetry.execute(
      [:pulsar, :consumer, :chunk, :discarded],
      %{received_chunks: map_size(ctx.chunks), num_chunks: ctx.num_chunks_from_msg},
      Map.merge(decoder.metadata.(), %{uuid: uuid, reason: :queue_full})
    )

    deliver_incomplete(ctx, :queue_full)
    Map.delete(decoder.chunks, uuid)
  end

  defp deliver_incomplete(ctx, reason) do
    {payload, metadata} = ChunkedMessageContext.assemble(ctx)
    metadata = Map.merge(metadata, %{complete: false, error: reason, received_chunks: map_size(ctx.chunks)})
    message = build_message_from_chunk(metadata, payload, :incomplete_chunked_message)
    send(self(), {:broker_message, message})
  end
end
