defmodule Pulsar.Producer.ChunkTest do
  @moduledoc false
  use ExUnit.Case, async: true

  alias Pulsar.Producer.Chunk
  alias Pulsar.Protocol
  alias Pulsar.Protocol.Binary.Pulsar.Proto, as: Binary

  @metadata %Binary.MessageMetadata{producer_name: "producer", sequence_id: 0, publish_time: 1_900_000_000_000}

  describe "split/4" do
    test "returns a payload that just fits whole" do
      assert Chunk.split("12345678", @metadata, 8, nil) == {:ok, [{"12345678", nil}]}
      assert Chunk.split(<<>>, @metadata, 8, nil) == {:ok, [{<<>>, nil}]}
    end

    test "slices one that does not, in order, under one uuid" do
      assert {:ok, [{"12345678", first}, {"9", second}]} = Chunk.split("123456789", @metadata, 8, nil)

      assert %{chunk_id: 0, num_chunks: 2, total_chunk_msg_size: 9, uuid: uuid} = first
      assert second == %{chunk_id: 1, num_chunks: 2, total_chunk_msg_size: 9, uuid: uuid}
    end

    test "fills the broker's limit as far as the metadata allows" do
      metadata = %{@metadata | partition_key: "key", uncompressed_size: 2_000}
      assert {:ok, chunks} = Chunk.split(:binary.copy("x", 2_000), metadata, 5_000_000, 1_000)

      assert Enum.map(chunks, fn {slice, _chunk} -> byte_size(slice) end) == [860, 860, 280]
    end

    test "keeps each frame within the broker's limit, whatever the metadata it repeats" do
      payload = :binary.copy("x", 100_000)
      limit = 1_000

      for key_size <- [0, 100, 700] do
        metadata = %{@metadata | partition_key: String.duplicate("k", key_size)}
        assert {:ok, chunks} = Chunk.split(payload, metadata, 5_000_000, limit)

        assert Enum.map_join(chunks, &elem(&1, 0)) == payload
        assert Enum.all?(chunks, fn {slice, chunk} -> frame_size(slice, chunk, metadata) <= limit end)
      end
    end

    test "refuses a message whose metadata alone fills the broker's limit" do
      metadata = %{@metadata | partition_key: String.duplicate("k", 1_000)}

      assert Chunk.split("x", metadata, 5_000_000, 1_000) == {:error, :metadata_too_large}
    end
  end

  # With a sequence id and a producer id as wide as a long-lived producer's.
  defp frame_size(slice, chunk, metadata) do
    command = %Binary.CommandSend{producer_id: 1_000_000, sequence_id: 1_000_000_000, is_chunk: true}
    metadata = Chunk.stamp(%{metadata | sequence_id: 1_000_000_000}, chunk)

    command |> Protocol.encode(metadata, slice) |> IO.iodata_length()
  end
end
