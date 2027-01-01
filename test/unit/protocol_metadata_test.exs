defmodule Pulsar.Protocol.MetadataTest do
  use ExUnit.Case, async: true

  alias Pulsar.Protocol.Binary.Pulsar.Proto, as: Binary
  alias Pulsar.Protocol.Metadata

  @parts [
    {Metadata.Options, Binary.MessageMetadata},
    {Metadata.Entry, Binary.MessageMetadata},
    {Metadata.BatchPosition, Binary.SingleMessageMetadata}
  ]

  test "declares each field as the schema does" do
    for {part, whole} <- @parts, {number, field} <- part.__message_props__().field_props do
      # Only the name in JSON and the default, which no part relies on, may differ.
      assert %{field | json_name: nil, default: nil} ==
               %{whole.__message_props__().field_props[number] | json_name: nil, default: nil}
    end
  end

  test "reads as one message when its parts follow each other" do
    options = %Metadata.Options{partition_key: "key", properties: [%Binary.KeyValue{key: "a", value: "b"}]}
    entry = %Metadata.Entry{producer_name: "producer", sequence_id: 1, publish_time: 2, num_messages_in_batch: 1}

    assert Binary.MessageMetadata.decode(Metadata.Entry.encode(entry) <> Metadata.Options.encode(options)) ==
             %Binary.MessageMetadata{
               producer_name: "producer",
               sequence_id: 1,
               publish_time: 2,
               num_messages_in_batch: 1,
               partition_key: "key",
               properties: [%Binary.KeyValue{key: "a", value: "b"}]
             }
  end
end
