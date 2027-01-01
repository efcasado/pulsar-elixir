defmodule Pulsar.Producer.Chunk do
  @moduledoc false

  alias Pulsar.Protocol.Metadata

  # Checksum and size prefixes around the metadata, the CommandSend framing, and slack for the
  # sequence id and the chunk counters once their real values are known.
  @framing_overhead 64

  # Stands in while the budget is measured, so a message that turns out not to need chunking
  # never generates a uuid. Only its encoded length matters here.
  @uuid_placeholder "00000000-0000-0000-0000-000000000000"

  @type t :: %{
          uuid: String.t(),
          chunk_id: non_neg_integer(),
          num_chunks: pos_integer(),
          total_chunk_msg_size: non_neg_integer()
        }

  @doc """
  Splits a payload into the chunks it is published as, in order. One that fits is returned whole,
  with no chunk.

  A chunk holds at most `max_size` bytes of payload, and leaves room within `broker_limit` for the
  metadata and the encoded `options`, which each chunk repeats.
  """
  @spec split(binary(), Metadata.Entry.t(), binary(), non_neg_integer(), pos_integer() | nil) ::
          {:ok, [{binary(), t() | nil}]} | {:error, :metadata_too_large}
  def split(payload, metadata, options, max_size, broker_limit) do
    total_size = byte_size(payload)

    case chunk_size(metadata, options, total_size, max_size, broker_limit) do
      # The metadata on its own fills the broker's limit, and smaller chunks would only
      # repeat it, so no split can rescue this message.
      chunk_size when chunk_size < 1 -> {:error, :metadata_too_large}
      chunk_size when total_size > chunk_size -> {:ok, slice(payload, total_size, chunk_size)}
      _ -> {:ok, [{payload, nil}]}
    end
  end

  defp chunk_size(metadata, options, total_size, max_size, broker_limit)
       when is_integer(broker_limit) and broker_limit > 0 do
    placeholder = %{uuid: @uuid_placeholder, chunk_id: 0, num_chunks: 1, total_chunk_msg_size: total_size}
    metadata = metadata |> put_metadata(placeholder) |> Metadata.Entry.encode()
    min(max_size, broker_limit - byte_size(metadata) - byte_size(options) - @framing_overhead)
  end

  defp chunk_size(_metadata, _options, _total_size, max_size, _broker_limit), do: max_size

  defp slice(payload, total_size, chunk_size) do
    uuid = Uniq.UUID.uuid4()
    num_chunks = div(total_size + chunk_size - 1, chunk_size)

    Enum.map(0..(num_chunks - 1), fn chunk_id ->
      offset = chunk_id * chunk_size
      chunk = %{uuid: uuid, chunk_id: chunk_id, num_chunks: num_chunks, total_chunk_msg_size: total_size}

      {binary_part(payload, offset, min(total_size - offset, chunk_size)), chunk}
    end)
  end

  @doc """
  Marks the metadata of a message as that of a chunk, unless it is published whole.
  """
  @spec put_metadata(Metadata.Entry.t(), t() | nil) :: Metadata.Entry.t()
  def put_metadata(metadata, nil), do: metadata

  def put_metadata(metadata, chunk) do
    %{
      metadata
      | uuid: chunk.uuid,
        chunk_id: chunk.chunk_id,
        num_chunks_from_msg: chunk.num_chunks,
        total_chunk_msg_size: chunk.total_chunk_msg_size
    }
  end
end
