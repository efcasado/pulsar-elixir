defmodule Pulsar.Protocol.Metadata do
  @moduledoc false

  # Parts of MessageMetadata and SingleMessageMetadata, so that the sender and the worker each
  # encode what they know. Protobuf reads two encoded messages, one after the other, as one.
  # The fields are declared as in pulsar.proto.

  alias Pulsar.Protocol.Binary.Pulsar.Proto, as: Binary

  defmodule Options do
    @moduledoc false

    # What the sender of a message that is an entry of its own adds to its MessageMetadata.

    use Protobuf, syntax: :proto2, explicit_presence: true

    field(:properties, 4, repeated: true, type: Binary.KeyValue)
    field(:partition_key, 6, optional: true, type: :string)
    field(:event_time, 12, optional: true, type: :uint64)
    field(:ordering_key, 18, optional: true, type: :bytes)
    field(:deliver_at_time, 19, optional: true, type: :int64)
  end

  defmodule Entry do
    @moduledoc false

    # What the worker adds to the MessageMetadata of an entry.

    use Protobuf, syntax: :proto2, explicit_presence: true

    field(:producer_name, 1, required: true, type: :string)
    field(:sequence_id, 2, required: true, type: :uint64)
    field(:publish_time, 3, required: true, type: :uint64)
    field(:partition_key, 6, optional: true, type: :string)
    field(:compression, 8, optional: true, type: Binary.CompressionType, enum: true)
    field(:uncompressed_size, 9, optional: true, type: :uint32)
    field(:num_messages_in_batch, 11, optional: true, type: :int32)
    field(:schema_version, 16, optional: true, type: :bytes)
    field(:ordering_key, 18, optional: true, type: :bytes)
    field(:highest_sequence_id, 24, optional: true, type: :uint64)
    field(:uuid, 26, optional: true, type: :string)
    field(:num_chunks_from_msg, 27, optional: true, type: :int32)
    field(:total_chunk_msg_size, 28, optional: true, type: :int32)
    field(:chunk_id, 29, optional: true, type: :int32)
    field(:entry_hash_min, 33, optional: true, type: :uint32)
    field(:entry_hash_max, 34, optional: true, type: :uint32)
  end

  defmodule BatchPosition do
    @moduledoc false

    # What the worker adds to the SingleMessageMetadata of a message in a batch.

    use Protobuf, syntax: :proto2, explicit_presence: true

    field(:sequence_id, 8, optional: true, type: :uint64)
  end
end
