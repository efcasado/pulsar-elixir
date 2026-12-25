defmodule Pulsar.Producer.Batch do
  @moduledoc false

  # Groups batched messages into the entries they are published as, and encodes each. An entry's
  # sequence ids depend on whether the one before it went out, so the worker encodes one at a time.

  alias Pulsar.Hash
  alias Pulsar.Protocol
  alias Pulsar.Protocol.Binary.Pulsar.Proto, as: Binary

  @type message :: %{
          payload: binary(),
          partition_key: String.t() | nil,
          ordering_key: String.t() | nil,
          properties: map() | nil,
          event_time: integer() | nil,
          taken_at: integer(),
          size: non_neg_integer()
        }

  @typedoc "Messages with their callers, oldest first."
  @type t :: [{message(), GenServer.from()}]

  @type builder :: :default | :key_based | {:entry_buckets, [non_neg_integer()]}

  @doc """
  Groups a batch into entries, ordered by the first message of each.
  """
  @spec entries(t(), builder()) :: [t()]
  def entries(batch, :default), do: [batch]

  # Grouping on the ordering key ahead of the partition key is the order the broker resolves a
  # sticky key in, so messages bound for one consumer stay in one entry.
  def entries(batch, :key_based), do: group_in_order(batch, &key/1)

  # A segment of a scalable topic keeps each entry within one entry bucket, as PIP-486 has
  # producers do, so that the broker can dispatch a whole entry to the consumer owning its bucket.
  # Each message's key is in one bucket, so a key's messages stay in one entry, in order.
  def entries(batch, {:entry_buckets, splits}), do: group_in_order(batch, &bucket_of(splits, entry_hash(&1)))

  defp group_in_order(batch, group) do
    grouped = Enum.group_by(batch, group)

    batch
    |> Enum.map(group)
    |> Enum.uniq()
    |> Enum.map(&Map.fetch!(grouped, &1))
  end

  defp key({message, _from}), do: message.ordering_key || message.partition_key

  # The number of splits at or below the hash: the splits are the ascending start hashes of every
  # bucket after the first.
  defp bucket_of(splits, hash), do: Enum.count(splits, &(&1 <= hash))

  defp entry_hash(message) do
    case key(message) do
      nil -> 0
      key -> Hash.entry_bucket_hash(key)
    end
  end

  @doc """
  The lowest and highest entry hash among an entry's messages.
  """
  @spec entry_hash_range(t()) :: {non_neg_integer(), non_neg_integer()}
  def entry_hash_range(entry), do: entry |> Enum.map(&entry_hash/1) |> Enum.min_max()

  @doc """
  Encodes an entry whose messages take the sequence ids from `sequence_id` on. Returns `metadata`
  with what describes the entry, and its payload, uncompressed.
  """
  @spec encode(t(), integer(), Binary.MessageMetadata.t()) :: {Binary.MessageMetadata.t(), binary()}
  def encode([{first, _from} | _rest] = entry, sequence_id, metadata) do
    count = length(entry)

    payload =
      entry
      |> Enum.with_index(fn {message, _from}, index -> encode_message(message, sequence_id + index) end)
      |> IO.iodata_to_binary()

    metadata = %{
      metadata
      | sequence_id: sequence_id,
        # Advertising only the first id repeats the ids consumers see and leaves the broker's
        # high-water mark short of what was handed out.
        highest_sequence_id: sequence_id + count - 1,
        num_messages_in_batch: count,
        uncompressed_size: byte_size(payload),
        # Key_Shared reads the sticky key off the entry rather than the messages inside it, and
        # invents one per entry when it finds none, scattering a key across consumers.
        partition_key: first.partition_key,
        ordering_key: first.ordering_key
    }

    {metadata, payload}
  end

  defp encode_message(message, sequence_id) do
    metadata =
      Binary.SingleMessageMetadata.encode(%Binary.SingleMessageMetadata{
        payload_size: message.size,
        partition_key: message.partition_key,
        ordering_key: message.ordering_key,
        properties: Protocol.to_key_value_list(message.properties),
        event_time: message.event_time,
        sequence_id: sequence_id
      })

    <<byte_size(metadata)::32, metadata::binary, message.payload::binary>>
  end
end
