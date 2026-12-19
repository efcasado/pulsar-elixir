defmodule Pulsar.Consumer.Decoder do
  @moduledoc false

  # Turns what a broker delivers into Pulsar.Message structs: decoding what follows a message's
  # command, decompression, batch framing and chunk reassembly. It runs in the consumer worker
  # that received the delivery. A chunked message evicted or expired before it completes comes
  # back to that process as a {:broker_message, delivery}, so the worker delivers it like any
  # other.

  alias Pulsar.Consumer.Ack
  alias Pulsar.Consumer.ChunkedMessageContext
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
  @spec decode(term(), chunks(), non_neg_integer(), (-> map())) ::
          {[Pulsar.Message.t()], [Binary.MessageIdData.t()], non_neg_integer(), chunks()}
  def decode(delivery, chunks, max_pending, telemetry_metadata) do
    decoder = %{chunks: chunks, max_pending: max_pending, metadata: telemetry_metadata}

    {messages, skipped_ids, decoder, permits} =
      case delivery do
        {%Binary.CommandMessage{} = command, rest} ->
          decode_entry(decoder, Pulsar.Protocol.decode_message(command, rest))

        {commands, metadatas, payload, broker_metadatas, %{error: detail} = chunk_metadata} ->
          report_invalid_message(
            decoder,
            :incomplete_chunked_message,
            detail
          )

          chunk_metadata_full =
            Map.merge(chunk_metadata, %{
              commands: commands,
              metadatas: metadatas,
              broker_metadatas: broker_metadatas
            })

          message = build_message_from_chunk(chunk_metadata_full, payload, :incomplete_chunked_message)
          # The received chunks spent their permits on arrival; this delivery is synthetic.
          {[message], [], decoder, 0}
      end

    {messages, skipped_ids, permits, decoder.chunks}
  end

  defp decode_entry(decoder, {:invalid, command, bytes, validation_error}) do
    Logger.warning("Message for consumer #{command.consumer_id} failed validation: #{validation_error}")
    report_invalid_message(decoder, validation_error)
    message = build_invalid_message(command, bytes, validation_error)
    {[message], [], decoder, entry_permits(command, Pulsar.Message.num_broker_messages(message))}
  end

  defp decode_entry(decoder, {:ok, {command, metadata, payload, broker_metadata}}) do
    if chunked_message?(metadata) do
      # A chunk is a slice of the compressed message, so it cannot be decompressed
      # before the rest of the slices are back around it.
      {decoder, msgs} = maybe_assemble_chunked_message(decoder, command, metadata, payload, broker_metadata)
      # Each chunk is one broker delivery, whether or not it completes the message.
      {msgs, [], decoder, 1}
    else
      {msgs, skipped_ids} = build_messages_from_entry(command, metadata, payload, broker_metadata, decoder)
      count = length(skipped_ids) + Enum.sum(Enum.map(msgs, &Pulsar.Message.num_broker_messages/1))
      {msgs, skipped_ids, decoder, entry_permits(command, count)}
    end
  end

  @doc """
  Gives up on chunked messages incomplete after `expire_after` milliseconds.
  """
  @spec expire(chunks(), non_neg_integer(), (-> map())) :: chunks()
  def expire(chunks, expire_after, telemetry_metadata) do
    cleanup_expired_chunked_messages(%{chunks: chunks, metadata: telemetry_metadata}, expire_after).chunks
  end

  # The broker charges a partly acknowledged entry only for the messages its ack_set still marks
  # outstanding.
  defp entry_permits(%{ack_set: ack_set}, count) when ack_set in [nil, []], do: count

  defp entry_permits(%{ack_set: ack_set}, _count) do
    for word <- ack_set, <<(bit::1 <- <<word::64>>)>>, reduce: 0 do
      owed -> owed + bit
    end
  end

  defp maybe_uncompress(%Binary.MessageMetadata{compression: :NONE}, payload), do: {:ok, payload}

  # The declared size is the ceiling every codec decodes against, as in the Java client.
  defp maybe_uncompress(%Binary.MessageMetadata{} = metadata, compressed_payload) do
    case uncompress(metadata, compressed_payload) do
      {:ok, payload} -> verify_uncompressed_size(payload, metadata.uncompressed_size)
      error -> error
    end
  end

  defp uncompress(%Binary.MessageMetadata{compression: :ZLIB} = metadata, compressed_payload) do
    stream = :zlib.open()

    try do
      :zlib.inflateInit(stream)
      inflate_bounded(stream, compressed_payload, metadata.uncompressed_size, [], 0)
    catch
      :error, :data_error -> {:error, :data_error}
    after
      :zlib.close(stream)
    end
  end

  defp uncompress(%Binary.MessageMetadata{compression: :LZ4} = metadata, compressed_payload) do
    NimbleLZ4.decompress(compressed_payload, metadata.uncompressed_size)
  end

  defp uncompress(%Binary.MessageMetadata{compression: :ZSTD} = metadata, compressed_payload) do
    {:ok, context} = :zstd.context(:decompress)

    try do
      decompress_bounded(context, compressed_payload, metadata.uncompressed_size, [], 0)
    catch
      :error, {:zstd_error, _} = reason -> {:error, reason}
    after
      :zstd.close(context)
    end
  end

  defp uncompress(%Binary.MessageMetadata{compression: :SNAPPY} = metadata, compressed_payload) do
    limit = metadata.uncompressed_size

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

  # Chunk ids outside the range the producer announced can fill the context without chunk 0
  # ever arriving, leaving nothing that describes the reassembled payload.
  defp uncompress_assembled(nil, _payload, _total_chunk_msg_size, _ctx) do
    {:error, :missing_first_chunk}
  end

  defp uncompress_assembled(metadata, payload, total_chunk_msg_size, ctx)
       when total_chunk_msg_size in [0, nil] or byte_size(payload) == total_chunk_msg_size do
    if independently_compressed_chunks?(ctx) do
      {:error, :unsupported_chunk_framing}
    else
      maybe_uncompress(metadata, payload)
    end
  end

  defp uncompress_assembled(_metadata, payload, total_chunk_msg_size, _ctx) do
    {:error, {:total_chunk_msg_size_mismatch, expected: total_chunk_msg_size, actual: byte_size(payload)}}
  end

  defp independently_compressed_chunks?(%ChunkedMessageContext{num_chunks_from_msg: num_chunks} = ctx)
       when num_chunks > 1 do
    case ChunkedMessageContext.metadata(ctx, 0) do
      %Binary.MessageMetadata{compression: compression} when compression != :NONE ->
        Enum.all?(0..(num_chunks - 1), &independently_compressed_chunk?(ctx, &1))

      _ ->
        false
    end
  end

  defp independently_compressed_chunks?(_ctx), do: false

  defp independently_compressed_chunk?(ctx, chunk_id) do
    with %Binary.MessageMetadata{} = metadata <- ChunkedMessageContext.metadata(ctx, chunk_id),
         payload when is_binary(payload) <- Map.get(ctx.chunks, chunk_id),
         {:ok, _uncompressed} <- maybe_uncompress(metadata, payload) do
      true
    else
      _ -> false
    end
  end

  # A payload the codec accepted is only whole if it is the size the producer recorded
  # before compressing.
  defp verify_uncompressed_size(payload, size) when byte_size(payload) == size, do: {:ok, payload}

  defp verify_uncompressed_size(payload, size) do
    {:error, {:uncompressed_size_mismatch, expected: size, actual: byte_size(payload)}}
  end

  # A partly acknowledged entry is redelivered whole, carrying a set of what is still owed, and a
  # compacted topic leaves entries holding messages compaction has replaced. Neither is delivered,
  # and both still count towards their entry, so they come back to be counted off.
  defp build_messages_from_unwrapped(command, metadata, broker_metadata, unwrapped_messages) do
    # Preserve the broker's batch-index state on each unwrapped id. A later cumulative ack uses
    # it as its starting point instead of making previously acknowledged messages outstanding.
    base_message_id = %{command.message_id | ack_set: command.ack_set}
    batch_size = length(unwrapped_messages)
    outstanding = Ack.outstanding(command.ack_set)

    {delivered, skipped} =
      unwrapped_messages
      |> Enum.with_index()
      |> Enum.split_with(fn {{single_metadata, _payload}, index} ->
        deliverable?(single_metadata, outstanding, index)
      end)

    messages =
      Enum.map(delivered, fn {{single_metadata, payload}, index} ->
        %Pulsar.Message{
          payload: payload,
          message_id: unwrapped_message_id(base_message_id, single_metadata, index, batch_size),
          chunk_metadata: nil,
          raw: %{
            command: command,
            metadata: metadata,
            single_metadata: single_metadata,
            broker_metadata: broker_metadata
          }
        }
      end)

    skipped_ids =
      Enum.map(skipped, fn {{single_metadata, _payload}, index} ->
        unwrapped_message_id(base_message_id, single_metadata, index, batch_size)
      end)

    {messages, skipped_ids}
  end

  # The width travels on the id so a deferred ack, arriving with nothing else, can still tell
  # when its entry is complete.
  defp unwrapped_message_id(base_message_id, nil, _index, _batch_size), do: base_message_id

  defp unwrapped_message_id(base_message_id, _single_metadata, index, batch_size) do
    %{base_message_id | batch_index: index, batch_size: batch_size}
  end

  # A delivery with no batch framing is one message, whatever set the entry arrived with.
  defp deliverable?(nil, _outstanding, _index), do: true

  defp deliverable?(single_metadata, outstanding, index) do
    Ack.deliverable?(outstanding, index) and not compacted_out?(single_metadata)
  end

  defp compacted_out?(%Binary.SingleMessageMetadata{compacted_out: true}), do: true
  defp compacted_out?(_single_metadata), do: false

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
        case unwrap_messages(metadata, uncompressed) do
          {:ok, unwrapped} ->
            build_messages_from_unwrapped(command, metadata, broker_metadata, unwrapped)

          {:error, :batch_deserialization_failed} ->
            report_invalid_message(decoder, :batch_deserialization_failed)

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

  defp report_invalid_message(decoder, reason, detail \\ nil) do
    :telemetry.execute(
      [:pulsar, :consumer, :message, :invalid],
      %{count: 1},
      Map.merge(decoder.metadata.(), %{reason: reason, decompression_reason: nil, detail: detail})
    )
  end

  defp build_message_from_chunk(chunk_metadata, payload, validation_error) do
    %Pulsar.Message{
      payload: payload,
      message_id: Map.get(chunk_metadata, :message_ids, []),
      chunk_metadata: chunk_metadata,
      validation_error: validation_error,
      raw: %{
        command: Map.get(chunk_metadata, :commands, []),
        metadata: Map.get(chunk_metadata, :metadatas, []),
        single_metadata: [],
        broker_metadata: Map.get(chunk_metadata, :broker_metadatas, [])
      }
    }
  end

  defp unwrap_messages(%Binary.MessageMetadata{num_messages_in_batch: count}, payload)
       when is_integer(count) and count > 0, do: parse_batch_messages(payload, count, [])

  defp unwrap_messages(%Binary.MessageMetadata{}, payload), do: {:ok, [{nil, payload}]}

  defp parse_batch_messages(<<>>, 0, acc), do: {:ok, Enum.reverse(acc)}
  defp parse_batch_messages(_trailing, 0, _acc), do: {:error, :batch_deserialization_failed}

  defp parse_batch_messages(<<metadata_size::32, metadata::bytes-size(metadata_size), data::binary>>, count, acc) do
    with {:ok, single_metadata} <- decode_single_metadata(metadata),
         payload_size = single_metadata.payload_size,
         <<payload::bytes-size(^payload_size), rest::binary>> <- data do
      parse_batch_messages(rest, count - 1, [{single_metadata, payload} | acc])
    else
      _ -> {:error, :batch_deserialization_failed}
    end
  end

  defp parse_batch_messages(_payload, _count, _acc), do: {:error, :batch_deserialization_failed}

  defp decode_single_metadata(metadata) do
    {:ok, Binary.SingleMessageMetadata.decode(metadata)}
  rescue
    _ -> :error
  end

  defp chunked_message?(%Binary.MessageMetadata{uuid: uuid, chunk_id: chunk_id})
       when is_binary(uuid) and is_integer(chunk_id) do
    true
  end

  defp chunked_message?(_metadata), do: false

  defp maybe_assemble_chunked_message(decoder, command, metadata, payload, broker_metadata) do
    base_message_id = command.message_id
    uuid = metadata.uuid
    chunk_id = metadata.chunk_id
    num_chunks = metadata.num_chunks_from_msg
    total_size = Map.get(metadata, :total_chunk_msg_size, 0)

    :telemetry.execute(
      [:pulsar, :consumer, :chunk, :received],
      %{chunk_id: chunk_id, num_chunks: num_chunks},
      Map.put(decoder.metadata.(), :uuid, uuid)
    )

    chunk_data = %{
      uuid: uuid,
      chunk_id: chunk_id,
      num_chunks: num_chunks,
      total_size: total_size,
      command: command,
      metadata: metadata,
      payload: payload,
      broker_metadata: broker_metadata,
      message_id: base_message_id
    }

    case Map.get(decoder.chunks, uuid) do
      nil -> create_chunk_context(decoder, chunk_data)
      ctx -> add_chunk_to_context(decoder, ctx, chunk_data)
    end
  end

  defp create_chunk_context(decoder, chunk_data) do
    if map_size(decoder.chunks) >= decoder.max_pending do
      handle_chunk_queue_full(decoder, chunk_data)
    else
      do_create_chunk_context(decoder, chunk_data)
    end
  end

  defp do_create_chunk_context(decoder, chunk_data) do
    %{
      uuid: uuid,
      num_chunks: num_chunks,
      command: command,
      metadata: metadata,
      payload: payload,
      broker_metadata: broker_metadata
    } = chunk_data

    {:ok, ctx} = ChunkedMessageContext.new(command, metadata, payload, broker_metadata)
    put_chunk_context(decoder, uuid, ctx, num_chunks)
  end

  defp add_chunk_to_context(decoder, ctx, chunk_data) do
    %{
      uuid: uuid,
      num_chunks: num_chunks,
      command: command,
      metadata: metadata,
      payload: payload,
      broker_metadata: broker_metadata
    } = chunk_data

    {:ok, updated_ctx} = ChunkedMessageContext.add_chunk(ctx, command, metadata, payload, broker_metadata)
    put_chunk_context(decoder, uuid, updated_ctx, num_chunks)
  end

  defp put_chunk_context(decoder, uuid, ctx, num_chunks) do
    decoder = %{decoder | chunks: Map.put(decoder.chunks, uuid, ctx)}

    if ChunkedMessageContext.complete?(ctx) do
      complete_chunked_message(decoder, uuid, ctx, num_chunks)
    else
      {decoder, []}
    end
  end

  defp complete_chunked_message(decoder, uuid, ctx, num_chunks) do
    metadata = ChunkedMessageContext.metadata(ctx, 0)
    assembled_payload = ChunkedMessageContext.assemble_payload(ctx)

    {complete_payload, validation_error} =
      case uncompress_assembled(metadata, assembled_payload, ctx.total_chunk_msg_size, ctx) do
        {:ok, payload} ->
          {payload, nil}

        {:error, reason} ->
          validation_error = report_unreadable_payload(decoder, reason)
          {assembled_payload, validation_error}
      end

    :telemetry.execute(
      [:pulsar, :consumer, :chunk, :complete],
      %{
        num_chunks: ctx.num_chunks_from_msg,
        total_size: byte_size(complete_payload),
        age_ms: ChunkedMessageContext.age_ms(ctx)
      },
      Map.merge(decoder.metadata.(), %{uuid: uuid, validation_error: validation_error})
    )

    decoder = %{decoder | chunks: Map.delete(decoder.chunks, uuid)}

    chunk_metadata = %{
      chunked: true,
      complete: true,
      uuid: uuid,
      num_chunks: num_chunks,
      message_ids: ChunkedMessageContext.all_message_ids(ctx),
      commands: ctx.commands,
      metadatas: ctx.metadatas,
      broker_metadatas: ctx.broker_metadatas
    }

    message = build_message_from_chunk(chunk_metadata, complete_payload, validation_error)
    {decoder, [message]}
  end

  defp handle_chunk_queue_full(decoder, chunk_data) do
    case ChunkedMessageContext.pop_oldest(decoder.chunks) do
      {{oldest_uuid, oldest_ctx}, remaining} ->
        Logger.warning("Chunk queue full (#{decoder.max_pending}), evicting oldest chunked message #{oldest_uuid}")

        :telemetry.execute(
          [:pulsar, :consumer, :chunk, :discarded],
          %{received_chunks: oldest_ctx.received_chunks, num_chunks: oldest_ctx.num_chunks_from_msg},
          Map.merge(decoder.metadata.(), %{uuid: oldest_uuid, reason: :queue_full})
        )

        partial_payload = ChunkedMessageContext.assemble_payload(oldest_ctx)
        all_message_ids = ChunkedMessageContext.all_message_ids(oldest_ctx)

        chunk_metadata = %{
          chunked: true,
          complete: false,
          error: :queue_full,
          uuid: oldest_uuid,
          message_ids: all_message_ids,
          received_chunks: oldest_ctx.received_chunks
        }

        send(
          self(),
          {:broker_message,
           {oldest_ctx.commands, oldest_ctx.metadatas, partial_payload, oldest_ctx.broker_metadatas, chunk_metadata}}
        )

        decoder = %{decoder | chunks: remaining}

        do_create_chunk_context(decoder, chunk_data)

      {nil, _remaining} ->
        do_create_chunk_context(decoder, chunk_data)
    end
  end

  defp cleanup_expired_chunked_messages(decoder, expire_after) do
    {expired, remaining} = ChunkedMessageContext.pop_expired(decoder.chunks, expire_after)

    if !Enum.empty?(expired) do
      Logger.warning("Cleaning up #{length(expired)} expired chunked message(s)")

      Enum.each(expired, fn {uuid, ctx} ->
        :telemetry.execute(
          [:pulsar, :consumer, :chunk, :expired],
          %{
            age_ms: ChunkedMessageContext.age_ms(ctx),
            received_chunks: ctx.received_chunks,
            num_chunks: ctx.num_chunks_from_msg
          },
          Map.merge(decoder.metadata.(), %{uuid: uuid, reason: :expired})
        )

        partial_payload = ChunkedMessageContext.assemble_payload(ctx)
        all_message_ids = ChunkedMessageContext.all_message_ids(ctx)

        chunk_metadata = %{
          chunked: true,
          complete: false,
          error: :expired,
          uuid: uuid,
          message_ids: all_message_ids,
          received_chunks: ctx.received_chunks
        }

        send(
          self(),
          {:broker_message, {ctx.commands, ctx.metadatas, partial_payload, ctx.broker_metadatas, chunk_metadata}}
        )
      end)
    end

    %{decoder | chunks: remaining}
  end
end
