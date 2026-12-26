defmodule Pulsar.Consumer.ChunkedMessageContext do
  @moduledoc false

  defstruct [
    :uuid,
    :num_chunks_from_msg,
    :total_chunk_msg_size,
    :created_at,
    chunks: %{},
    chunk_message_ids: %{},
    commands: [],
    metadatas: [],
    broker_metadatas: []
  ]

  @type t :: %__MODULE__{
          uuid: String.t(),
          chunks: %{non_neg_integer() => binary()},
          chunk_message_ids: %{non_neg_integer() => term()},
          num_chunks_from_msg: non_neg_integer(),
          total_chunk_msg_size: non_neg_integer() | nil,
          created_at: integer(),
          commands: [term()],
          metadatas: [term()],
          broker_metadatas: [term()]
        }

  def new({_, metadata, _, _} = entry) do
    ctx = %__MODULE__{
      uuid: metadata.uuid,
      num_chunks_from_msg: metadata.num_chunks_from_msg,
      created_at: System.monotonic_time(:millisecond)
    }

    add_chunk(ctx, entry)
  end

  # A redelivery replaces the payload and ACK id, but raw keeps every delivery.
  def add_chunk(ctx, {command, metadata, payload, broker_metadata}) do
    id = metadata.chunk_id

    %{
      ctx
      | chunks: Map.put(ctx.chunks, id, payload),
        chunk_message_ids: Map.put(ctx.chunk_message_ids, id, command.message_id),
        total_chunk_msg_size: if(id == 0, do: metadata.total_chunk_msg_size, else: ctx.total_chunk_msg_size),
        commands: [command | ctx.commands],
        metadatas: [metadata | ctx.metadatas],
        broker_metadatas: [broker_metadata | ctx.broker_metadatas]
    }
  end

  def complete?(ctx), do: map_size(ctx.chunks) == ctx.num_chunks_from_msg

  def assemble(ctx) do
    payload =
      0..(ctx.num_chunks_from_msg - 1)
      |> Enum.map(fn id -> Map.get(ctx.chunks, id, "") end)
      |> IO.iodata_to_binary()

    metadata = %{
      chunked: true,
      uuid: ctx.uuid,
      message_ids: Map.values(ctx.chunk_message_ids),
      commands: Enum.reverse(ctx.commands),
      metadatas: Enum.reverse(ctx.metadatas),
      broker_metadatas: Enum.reverse(ctx.broker_metadatas)
    }

    {payload, metadata}
  end

  def age_ms(ctx), do: System.monotonic_time(:millisecond) - ctx.created_at
end
