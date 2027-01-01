defmodule Pulsar.Test.Support.Delivery do
  @moduledoc """
  Builds the `{command, rest}` a connection hands a consumer worker for a `MESSAGE` frame, so a
  test's delivery is decoded by `Pulsar.Protocol.decode_message/2`, as a broker's is.
  """

  alias Pulsar.Protocol
  alias Pulsar.Protocol.Binary.Pulsar.Proto, as: Binary
  alias Pulsar.Protocol.Codec
  alias Pulsar.Protocol.Metadata

  @doc """
  The delivery of `payload` under `metadata`.

  Required metadata fields left unset get a placeholder, so the frame decodes. A
  `num_messages_in_batch` of 1 is written out, marking a batch of one rather than a message
  sent on its own.
  """
  @spec message(Binary.CommandMessage.t(), struct(), binary()) ::
          {Binary.CommandMessage.t(), binary()}
  def message(command, metadata, payload) do
    metadata = %{
      metadata
      | producer_name: metadata.producer_name || "producer",
        sequence_id: metadata.sequence_id || 0,
        publish_time: metadata.publish_time || 0
    }

    command = %{command | consumer_id: command.consumer_id || 0}
    batch_count = if metadata.num_messages_in_batch == 1, do: 1
    encoded = Codec.encode(metadata) <> Metadata.encode(num_messages_in_batch: batch_count)
    frame = IO.iodata_to_binary(Protocol.encode(command, encoded, payload))
    <<_total_size::32, size::32, _command::bytes-size(size), rest::binary>> = frame

    {command, rest}
  end

  @doc """
  The delivery of a message whose checksum does not match, so it fails validation with
  `:checksum_mismatch` and `payload` recovered.
  """
  @spec corrupt(Binary.CommandMessage.t(), binary()) :: {Binary.CommandMessage.t(), binary()}
  def corrupt(command, payload) do
    {command, <<magic::16, checksum::32, checksummed::binary>>} =
      message(command, %Binary.MessageMetadata{}, payload)

    {command, <<magic::16, Bitwise.bxor(checksum, 1)::32, checksummed::binary>>}
  end

  @doc """
  The delivery of a message whose metadata does not decode under a valid checksum, so it fails
  validation with `:malformed_message_metadata` and `payload` recovered.
  """
  @spec malformed_metadata(Binary.CommandMessage.t(), binary()) :: {Binary.CommandMessage.t(), binary()}
  def malformed_metadata(command, payload) do
    checksummed = <<1::32, 0, payload::binary>>
    {command, <<0x0E01::16, :crc32cer.nif(checksummed)::32, checksummed::binary>>}
  end
end
