defmodule Pulsar.Producer.CompressionTest do
  @moduledoc false
  use ExUnit.Case, async: true

  alias Pulsar.Producer.Options
  alias Pulsar.Producer.Worker
  alias Pulsar.Protocol.Binary.Pulsar.Proto, as: Binary
  alias Pulsar.Test.Support.BrokerStub
  alias Pulsar.Test.Support.ProducerState

  for batched <- [false, true] do
    test "native zstd produces a binary wire payload (batching: #{batched})" do
      broker = start_supervised!({BrokerStub, self()})

      state =
        ProducerState.new(broker,
          compression: :zstd,
          compression_level: 3,
          batch_enabled: unquote(batched),
          batch_size: 1,
          send_timeout: false
        )

      for payload <- [<<>>, "a normal payload", :binary.copy("abcdefgh", 262_144)] do
        send = {:send_message, payload, ProducerState.metadata(state, payload), {self(), make_ref()}}
        assert {:noreply, _state} = ProducerState.written(Worker.handle_cast(send, state))

        assert [entry] = BrokerStub.published()
        assert entry.metadata.compression == :ZSTD
        assert is_binary(entry.payload)

        plain = entry.payload |> :zstd.decompress() |> IO.iodata_to_binary()
        assert entry.metadata.uncompressed_size == byte_size(plain)

        if unquote(batched) do
          <<metadata_size::32, encoded_metadata::binary-size(metadata_size), actual::binary>> = plain
          metadata = Binary.SingleMessageMetadata.decode(encoded_metadata)
          assert entry.metadata.num_messages_in_batch == 1
          assert metadata.payload_size == byte_size(payload)
          assert actual == payload
        else
          assert plain == payload
        end
      end
    end
  end

  for {codec, wire} <- [lz4: :LZ4, zlib: :ZLIB, snappy: :SNAPPY] do
    test "#{codec} sends a payload the codec's own library reads back" do
      broker = start_supervised!({BrokerStub, self()})
      state = ProducerState.new(broker, compression: unquote(codec), send_timeout: false)
      payload = :binary.copy("abcdefgh", 1_024)

      send = {:send_message, payload, ProducerState.metadata(state, payload), {self(), make_ref()}}
      assert {:noreply, _state} = ProducerState.written(Worker.handle_cast(send, state))

      assert [entry] = BrokerStub.published()
      assert entry.metadata.compression == unquote(wire)
      assert entry.metadata.uncompressed_size == byte_size(payload)
      assert byte_size(entry.payload) < byte_size(payload)
      assert decompress(unquote(codec), entry.payload, byte_size(payload)) == payload
    end
  end

  describe "zstd level" do
    test "defaults to 3 and follows a {:zstd, level: n} option" do
      for {compression, level} <- [{:zstd, 3}, {{:zstd, [level: 1]}, 1}, {{:zstd, [level: 22]}, 22}] do
        opts =
          [topic: "persistent://public/default/level", compression: compression]
          |> Options.validate!()
          |> Keyword.put(:kept_epoch, :atomics.new(1, []))

        assert {:ok, state, _continue} = Worker.init(opts)
        assert state.compression == :zstd
        assert state.compression_level == level
      end
    end

    test "is what the payload is compressed at" do
      broker = start_supervised!({BrokerStub, self()})
      payload = :binary.copy("abcdefgh", 262_144)

      for level <- [1, 3, 22] do
        state = ProducerState.new(broker, compression: :zstd, compression_level: level, send_timeout: false)

        send = {:send_message, payload, ProducerState.metadata(state, payload), {self(), make_ref()}}
        assert {:noreply, _state} = ProducerState.written(Worker.handle_cast(send, state))

        assert [entry] = BrokerStub.published()
        assert entry.payload == IO.iodata_to_binary(:zstd.compress(payload, %{compressionLevel: level}))
      end
    end
  end

  defp decompress(:zlib, payload, _size), do: :zlib.uncompress(payload)

  defp decompress(:lz4, payload, size) do
    {:ok, plain} = NimbleLZ4.decompress(payload, size)
    plain
  end

  defp decompress(:snappy, payload, _size) do
    {:ok, plain} = :snappyer.decompress(payload)
    plain
  end
end
