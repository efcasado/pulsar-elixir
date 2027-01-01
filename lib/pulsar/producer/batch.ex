defmodule Pulsar.Producer.Batch do
  @moduledoc false

  alias Pulsar.Hash
  alias Pulsar.Protocol
  alias Pulsar.Protocol.Codec

  @type message :: %{
          payload: binary(),
          # Its options, encoded by Pulsar.Producer.Message.
          fields: binary(),
          partition_key: String.t() | nil,
          ordering_key: binary() | nil,
          taken_at: integer(),
          size: non_neg_integer()
        }

  @typedoc "Messages with their callers."
  @type t :: [{message(), GenServer.from()}]

  @type builder :: :default | :key_based | {:entry_buckets, [non_neg_integer()]}

  @doc """
  Groups a batch, oldest message first, into entries ordered by the first message of each.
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
  Encodes the payload of an entry, uncompressed. Its messages, oldest first, take the sequence ids
  from `sequence_id` on.
  """
  @spec encode(t(), integer()) :: iodata()
  def encode(entry, sequence_id) do
    payload = encode_messages(entry, sequence_id)

    # A pending batch can outlive every caller. Copy the entry once if a slice would pin a large binary.
    if Enum.any?(entry, fn {message, _from} -> Protocol.large_parent?(message.payload) end),
      do: IO.iodata_to_binary(payload),
      else: payload
  end

  defp encode_messages([], _sequence_id), do: []

  # Each message's size goes in front of its SingleMessageMetadata, whose options are encoded
  # already. Its payload size is field 3, and its sequence id field 8.
  defp encode_messages([{message, _from} | rest], sequence_id) do
    payload_size = Codec.varint(message.size)
    id = Codec.varint(sequence_id)
    size = byte_size(message.fields) + 2 + byte_size(payload_size) + byte_size(id)

    [
      <<size::32, message.fields::binary, 3::5, 0::3, payload_size::binary, 8::5, 0::3, id::binary>>,
      message.payload | encode_messages(rest, sequence_id + 1)
    ]
  end
end
