defmodule Pulsar.Producer.Pending do
  @moduledoc false

  # The entries a producer has published and the broker has not answered for, keyed by the sequence
  # id each went out under. A batch is one entry, kept under the first of its messages' ids. Each
  # chunk of a chunked message is an entry of its own, and all of them share the message's caller.

  alias Pulsar.Producer.Batch
  alias Pulsar.Producer.Chunk
  alias Pulsar.Protocol
  alias Pulsar.Protocol.Binary.Pulsar.Proto, as: Binary

  @enforce_keys [:callers, :taken_at, :frame]
  defstruct [:callers, :taken_at, :frame, :chunk, :message_id, stored: false]

  @type t :: %__MODULE__{
          callers: [GenServer.from()],
          # Of its oldest message.
          taken_at: integer(),
          # Kept so that it can be sent again after a reconnection.
          frame: iodata(),
          chunk: Chunk.t() | nil,
          # A chunk the broker has stored waits here for the rest of its message. It has no message
          # id when the broker only said so on a reconnection.
          stored: boolean(),
          message_id: Binary.MessageIdData.t() | nil
        }

  @type entries :: %{optional(integer()) => t()}

  # A send held for a segment or a new connection can wait indefinitely. Its keys and
  # properties can be slices of the same input as its payload.
  @spec detach_send(binary(), keyword()) :: {binary(), keyword()}
  def detach_send(payload, opts), do: {Protocol.detach(payload), Enum.map(opts, &detach_field/1)}

  @spec detach_batch(Batch.t()) :: Batch.t()
  def detach_batch(messages) do
    for {message, from} <- messages, do: {Map.new(message, &detach_field/1), from}
  end

  defp detach_field({:properties, properties}) when is_non_struct_map(properties) do
    {:properties, Map.new(properties, fn {key, value} -> {detach_property(key), detach_property(value)} end)}
  end

  defp detach_field({key, value}) when is_binary(value), do: {key, Protocol.detach(value)}
  defp detach_field(field), do: field

  defp detach_property(value) when is_binary(value), do: Protocol.detach(value)
  defp detach_property([head | tail]), do: [detach_property(head) | detach_property(tail)]
  defp detach_property(value), do: value

  @doc """
  Records the broker's receipt for `sequence_id`.

  Returns the entry it completes with the message id to answer its callers with. A chunk completes
  its message once every other chunk is stored, and is `:incomplete` until then. A message with a
  chunk that has no message id is answered as `:deduplicated`.
  """
  @spec acknowledge(entries(), integer(), Binary.MessageIdData.t()) ::
          {:ok, t(), Pulsar.Producer.send_result(), entries()}
          | {:incomplete, entries()}
          | :error
  def acknowledge(pending, sequence_id, message_id) do
    case pending do
      %{^sequence_id => %{chunk: nil} = entry} ->
        {:ok, entry, message_id, Map.delete(pending, sequence_id)}

      %{^sequence_id => %{chunk: %{uuid: uuid} = chunk} = entry} ->
        pending = %{pending | sequence_id => %{entry | stored: true, message_id: message_id}}
        stored = Map.filter(pending, &match?({_id, %{stored: true, chunk: %{uuid: ^uuid}}}, &1))

        if map_size(stored) == chunk.num_chunks,
          do: {:ok, entry, chunked_message_id(Map.values(stored), chunk), Map.drop(pending, Map.keys(stored))},
          else: {:incomplete, pending}

      _untracked ->
        :error
    end
  end

  defp chunked_message_id(stored, chunk) do
    message_ids = stored |> Enum.sort_by(& &1.chunk.chunk_id) |> Enum.map(& &1.message_id)

    if Enum.any?(message_ids, &is_nil/1) do
      :deduplicated
    else
      %{
        first_chunk_message_id: List.first(message_ids),
        last_chunk_message_id: List.last(message_ids),
        uuid: chunk.uuid,
        num_chunks: chunk.num_chunks
      }
    end
  end

  @doc """
  Removes the entry under `sequence_id` and returns its callers. A chunk takes the rest of its
  message with it: nothing can complete it now.
  """
  @spec pop(entries(), integer()) :: {:ok, [GenServer.from()], entries()} | :error
  def pop(pending, sequence_id) do
    case Map.pop(pending, sequence_id) do
      {nil, _pending} -> :error
      {entry, pending} -> {:ok, entry.callers, drop_message(pending, entry.chunk)}
    end
  end

  defp drop_message(pending, nil), do: pending

  defp drop_message(pending, %{uuid: uuid}),
    do: Map.reject(pending, fn {_id, entry} -> match?(%{chunk: %{uuid: ^uuid}}, entry) end)

  @doc """
  Marks the chunks up to `persisted`, the highest sequence id the broker has stored, as stored.
  Returns one sequence id for each message that is now stored whole.
  """
  @spec settle_chunks(entries(), integer()) :: {[integer()], entries()}
  def settle_chunks(pending, persisted) do
    pending =
      Map.new(pending, fn
        {sequence_id, %{chunk: %{}} = entry} when sequence_id <= persisted -> {sequence_id, %{entry | stored: true}}
        entry -> entry
      end)

    stored = for {sequence_id, %{chunk: %{} = chunk, stored: true}} <- pending, do: {sequence_id, chunk}

    whole =
      for {_uuid, [{sequence_id, chunk} | _rest] = chunks} <- Enum.group_by(stored, fn {_id, chunk} -> chunk.uuid end),
          length(chunks) == chunk.num_chunks,
          do: sequence_id

    {whole, pending}
  end

  @doc """
  The frames to send again after a reconnection, in the order they first went out.
  """
  @spec unstored(entries()) :: [{integer(), iodata()}]
  def unstored(pending) do
    Enum.sort(for {sequence_id, %{stored: false, frame: frame}} <- pending, do: {sequence_id, frame})
  end

  @doc """
  The sequence id of the entry that spent `sequence_id`. A batch spends one for each message.
  """
  @spec holding(entries(), integer()) :: integer() | nil
  def holding(pending, sequence_id) when is_map_key(pending, sequence_id), do: sequence_id

  def holding(pending, sequence_id) do
    Enum.find_value(pending, fn {first, entry} ->
      if first < sequence_id and sequence_id < first + length(entry.callers), do: first
    end)
  end

  @doc """
  The sequence ids of the entries taken at or before `cutoff`, in the order they went out.
  """
  @spec due(entries(), integer()) :: [integer()]
  def due(pending, cutoff) do
    Enum.sort(for {sequence_id, %{taken_at: taken_at}} when taken_at <= cutoff <- pending, do: sequence_id)
  end

  @doc """
  When the entry waiting longest was taken.
  """
  @spec oldest(entries()) :: integer() | nil
  def oldest(pending) do
    Enum.min(for({_sequence_id, entry} <- pending, do: entry.taken_at), fn -> nil end)
  end

  @doc """
  Everyone waiting for an answer, with the caller of a chunked message listed once.
  """
  @spec callers(entries()) :: [GenServer.from()]
  def callers(pending) do
    pending |> Enum.flat_map(fn {_sequence_id, entry} -> entry.callers end) |> Enum.uniq()
  end
end
