defmodule Pulsar.Producer.Batch do
  @moduledoc false

  alias Pulsar.Hash
  alias Pulsar.Protocol
  alias Pulsar.Protocol.Binary.Pulsar.Proto, as: Binary
  alias Pulsar.Protocol.Codec

  @type message :: %{
          payload: binary(),
          partition_key: String.t() | nil,
          ordering_key: binary() | nil,
          properties: map() | nil,
          event_time: integer() | nil,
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
  Encodes an entry whose messages, oldest first, take the sequence ids from `sequence_id` on.
  Returns `metadata` with what describes the entry, and its payload, uncompressed.
  """
  @spec encode(t(), integer(), Binary.MessageMetadata.t()) :: {Binary.MessageMetadata.t(), iodata()}
  def encode([{first, _from} | _rest] = entry, sequence_id, metadata) do
    count = length(entry)

    payload = encode_messages(entry, sequence_id)

    # A pending batch can outlive every caller. Copy the entry once if a slice would pin a large binary.
    payload =
      if Enum.any?(entry, fn {message, _from} -> Protocol.large_parent?(message.payload) end),
        do: IO.iodata_to_binary(payload),
        else: payload

    metadata = %{
      metadata
      | sequence_id: sequence_id,
        # Advertising only the first id repeats the ids consumers see and leaves the broker's
        # high-water mark short of what was handed out.
        highest_sequence_id: sequence_id + count - 1,
        num_messages_in_batch: count,
        uncompressed_size: IO.iodata_length(payload),
        # Key_Shared reads the sticky key off the entry rather than the messages inside it, and
        # invents one per entry when it finds none, scattering a key across consumers.
        partition_key: first.partition_key,
        ordering_key: first.ordering_key
    }

    {metadata, payload}
  end

  defp encode_messages([], _sequence_id), do: []

  defp encode_messages([{message, _from} | rest], sequence_id) do
    metadata = encode_metadata(message, sequence_id)
    [<<byte_size(metadata)::32, metadata::binary>>, message.payload | encode_messages(rest, sequence_id + 1)]
  end

  # A SingleMessageMetadata, in the bytes `Codec.encode/1` would give, with its fields appended to one binary.
  defp encode_metadata(%{partition_key: nil, ordering_key: nil, properties: nil, event_time: nil, size: size}, id),
    do: <<3::5, 0::3, Codec.varint(size)::binary, 8::5, 0::3, Codec.varint(id)::binary>>

  defp encode_metadata(message, sequence_id) do
    <<>>
    |> put_properties(message.properties)
    |> put_partition_key(message.partition_key)
    |> put_integer(3, message.size)
    |> put_event_time(message.event_time)
    |> put_ordering_key(message.ordering_key)
    |> put_integer(8, sequence_id)
  end

  defp put_properties(encoded, nil), do: encoded

  defp put_properties(encoded, properties) when is_map(properties) do
    Enum.reduce(properties, encoded, fn {key, value}, encoded ->
      key = key |> to_string() |> check_utf8(:properties)
      value = value |> to_string() |> check_utf8(:properties)
      size = 2 + prefixed_size(key) + prefixed_size(value)

      <<encoded::binary, 1::5, 2::3, Codec.varint(size)::binary>> |> put_binary(1, key) |> put_binary(2, value)
    end)
  end

  defp prefixed_size(binary), do: byte_size(Codec.varint(byte_size(binary))) + byte_size(binary)

  defp put_partition_key(encoded, nil), do: encoded
  defp put_partition_key(encoded, key), do: put_binary(encoded, 2, check_utf8(key, :partition_key))

  defp put_event_time(encoded, time) when time in [nil, 0], do: encoded
  defp put_event_time(encoded, time) when time in 1..0xFFFFFFFFFFFFFFFF, do: put_integer(encoded, 5, time)
  defp put_event_time(_encoded, time), do: raise(ArgumentError, "invalid :event_time: #{inspect(time)}")

  defp put_ordering_key(encoded, nil), do: encoded
  defp put_ordering_key(encoded, key) when is_binary(key), do: put_binary(encoded, 7, key)

  defp put_binary(encoded, field, binary),
    do: <<encoded::binary, field::5, 2::3, Codec.varint(byte_size(binary))::binary, binary::binary>>

  defp put_integer(encoded, field, integer), do: <<encoded::binary, field::5, 0::3, Codec.varint(integer)::binary>>

  defp check_utf8(string, option) do
    if String.valid?(string),
      do: string,
      else: raise(ArgumentError, "expected #{inspect(option)} to be valid UTF-8, got: #{inspect(string)}")
  end
end
