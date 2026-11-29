defmodule Pulsar.Consumer.WorkerTest do
  @moduledoc false
  use ExUnit.Case, async: true

  alias Pulsar.Consumer.Ack
  alias Pulsar.Consumer.Worker
  alias Pulsar.Protocol.Binary.Pulsar.Proto, as: Binary

  defmodule Callback do
    @moduledoc false
    use Pulsar.Consumer.Callback

    def init(:refuse, _context), do: {:error, :init_refused}
    def init(init_args, context), do: {:ok, {init_args, context}}

    def handle_message(_message, state), do: {:ok, state}
  end

  defmodule Reporting do
    @moduledoc false
    use Pulsar.Consumer.Callback

    def init(pid, _context), do: {:ok, pid}

    def handle_message(message, pid) do
      send(pid, {:handled, message})
      {:ok, pid}
    end

    def handle_invalid_message(message, pid) do
      send(pid, {:invalid, message})
      {:ok, pid}
    end
  end

  defmodule RevokingCallback do
    @moduledoc false
    use Pulsar.Consumer.Callback

    def handle_message(message, {pid, gate} = state) do
      send(pid, {:handled, message.payload})
      :atomics.put(gate, 1, 1)
      {:ok, state}
    end
  end

  defmodule FailingCallback do
    @moduledoc false
    use Pulsar.Consumer.Callback

    def handle_message(%{payload: "first"}, pid), do: {:error, :processing_failed, pid}

    def handle_message(message, pid) do
      send(pid, {:handled, message})
      {:ok, pid}
    end
  end

  defmodule EndOfTopicCallback do
    @moduledoc false
    use Pulsar.Consumer.Callback

    def handle_message(_message, state), do: {:ok, state}

    def reached_end_of_topic(:started), do: {:noreply, :drained}
  end

  defmodule LifecycleCallback do
    @moduledoc false
    use Pulsar.Consumer.Callback

    def init(:nil_state, _context), do: {:ok, nil}

    def handle_message(_message, state), do: {:ok, state}

    def handle_call(:callback_state, _from, state), do: {:reply, state, state}
    def handle_call(:stop, _from, _state), do: {:stop, :normal, :stopped, :call_state}

    def handle_cast(:stop, _state), do: {:stop, :shutdown, :cast_state}
    def handle_info(:stop, _state), do: {:stop, {:shutdown, :finished}, :info_state}

    def became_active(_state), do: {:stop, :normal, :active_state}
    def became_passive(_state), do: {:stop, :shutdown, :passive_state}
    def reached_end_of_topic(_state), do: {:stop, {:shutdown, :drained}, :end_state}
  end

  @topic "persistent://public/default/orders"
  @chunked "first second"

  def forward(_event, measurements, metadata, pid), do: send(pid, {:telemetry, measurements, metadata})

  defp worker_state do
    struct(Worker,
      topic: Pulsar.Topic.partition(@topic, 2),
      base_topic: @topic,
      partition: 2,
      subscription_name: "order-service",
      subscription_type: :shared,
      consumer_name: "orders-order-service-partition-2-1",
      callback_module: Callback
    )
  end

  # This path only casts to the broker, so the test process can stand in for one.
  defp reporting_state do
    struct(worker_state(),
      callback_module: Reporting,
      callback_state: self(),
      consumer_id: 1,
      broker_pid: self(),
      ready: true,
      acks: Ack.new(),
      flow_policy: :auto,
      flow_outstanding_permits: 100,
      flow_threshold: 0,
      flow_refill: 50
    )
  end

  defp compress(:ZLIB, payload), do: :zlib.compress(payload)
  defp compress(:LZ4, payload), do: NimbleLZ4.compress(payload)
  defp compress(:ZSTD, payload), do: IO.iodata_to_binary(:zstd.compress(payload))

  defp compress(:SNAPPY, payload) do
    {:ok, compressed} = :snappyer.compress(payload)
    compressed
  end

  defp delivery(compression, payload, opts) do
    metadata =
      struct(
        Binary.MessageMetadata,
        [producer_name: "orders-producer", compression: compression, num_messages_in_batch: 0] ++ opts
      )

    command = %Binary.CommandMessage{message_id: %Binary.MessageIdData{ledgerId: 1, entryId: 1}}

    {:broker_message, {command, metadata, IO.iodata_to_binary(payload), nil}}
  end

  defp batch_payload(payloads) do
    payloads
    |> Enum.map(fn payload ->
      metadata = Binary.SingleMessageMetadata.encode(%Binary.SingleMessageMetadata{payload_size: byte_size(payload)})
      <<byte_size(metadata)::32, metadata::binary, payload::binary>>
    end)
    |> IO.iodata_to_binary()
  end

  defp chunk_delivery(chunk_id, payload, opts) do
    delivery(
      :ZLIB,
      payload,
      [uuid: "orders-producer-1", chunk_id: chunk_id, num_chunks_from_msg: 2] ++ opts
    )
  end

  describe "callback initialization" do
    test "hands the callback its resolved topic and subscription" do
      assert {:noreply, state} = Worker.handle_continue({:init_callback, :args}, worker_state())

      assert {:args, context} = state.callback_state

      assert context == %{
               topic: "persistent://public/default/orders-partition-2",
               base_topic: @topic,
               partition: 2,
               segment: nil,
               subscription_name: "order-service",
               subscription_type: :shared,
               consumer_name: "orders-order-service-partition-2-1"
             }
    end

    test "marks the consumer ready only once the callback has initialized" do
      refute worker_state().ready

      assert {:noreply, state} = Worker.handle_continue({:init_callback, :args}, worker_state())
      assert state.ready
    end

    # After the worker is running, so a callback that refuses spends a restart rather than
    # failing Supervisor.start_child and leaving the controller retrying discovery forever.
    test "stops the worker when the callback refuses to initialize" do
      assert {:stop, :init_refused, _state} = Worker.handle_continue({:init_callback, :refuse}, worker_state())
    end

    test "a nil callback state remains initialized and receives delegated calls" do
      state = %{worker_state() | callback_module: LifecycleCallback}

      assert {:noreply, initialized} = Worker.handle_continue({:init_callback, :nil_state}, state)
      assert initialized.ready
      assert initialized.callback_state == nil

      assert {:reply, nil, carried} = Worker.handle_call(:callback_state, self(), initialized)
      assert carried.callback_state == nil
    end
  end

  describe "callback completion" do
    setup do
      {:ok, state: %{worker_state() | callback_module: LifecycleCallback, callback_state: :started, ready: true}}
    end

    test "carries standard stop results from calls, casts and info", %{state: state} do
      assert {:stop, :normal, :stopped, called} = Worker.handle_call(:stop, self(), state)
      assert called.callback_state == :call_state

      assert {:stop, :shutdown, casted} = Worker.handle_cast(:stop, state)
      assert casted.callback_state == :cast_state

      assert {:stop, {:shutdown, :finished}, informed} = Worker.handle_info(:stop, state)
      assert informed.callback_state == :info_state
    end

    test "lets active, passive and end-of-topic notifications stop the worker", %{state: state} do
      events = [
        {%Binary.CommandActiveConsumerChange{is_active: true}, :normal, :active_state},
        {%Binary.CommandActiveConsumerChange{is_active: false}, :shutdown, :passive_state},
        {%Binary.CommandReachedEndOfTopic{}, {:shutdown, :drained}, :end_state}
      ]

      for {event, reason, callback_state} <- events do
        assert {:stop, ^reason, stopped} = Worker.handle_info({:broker_message, event}, state)
        assert stopped.callback_state == callback_state
      end
    end

    test "preserves linked exit semantics", %{state: state} do
      assert {:noreply, ^state} = Worker.handle_info({:EXIT, self(), :normal}, state)
      assert {:stop, :shutdown, ^state} = Worker.handle_info({:EXIT, self(), :shutdown}, state)

      assert {:stop, {:shutdown, :finished}, ^state} =
               Worker.handle_info({:EXIT, self(), {:shutdown, :finished}}, state)

      assert {:stop, :boom, ^state} = Worker.handle_info({:EXIT, self(), :boom}, state)
    end
  end

  test "a shared stream cumulatively acknowledges local deliveries individually before draining" do
    first = %Binary.MessageIdData{ledgerId: 1, entryId: 1}
    second = %{first | entryId: 2}
    third = %{first | entryId: 3}
    gate = :atomics.new(1, [])
    :atomics.put(gate, 1, 1)

    state = %{
      reporting_state()
      | stream_gate: gate,
        stream_pending:
          [second, first, third]
          |> Enum.with_index()
          |> Map.new(fn {id, sequence} -> {Ack.cursor_position(id), {sequence, id}} end)
    }

    assert {:noreply, state, :infinity} = Worker.handle_cast(:drain_stream_segment, state)
    assert {:noreply, ^state} = Worker.handle_info(delivery(:NONE, "prefetched", []), state)

    assert {:reply, :ok, state, :infinity} = Worker.handle_call({:ack, [first]}, self(), state)
    assert_receive {:"$gen_cast", {:send_ack_with_receipt, {_pid, first_ref}, command}}
    assert command.ack_type == :Individual
    assert Enum.sort(command.message_id) == [first, second]
    assert map_size(state.stream_pending) == 1

    assert {:reply, :ok, state, :infinity} = Worker.handle_call({:ack, [third]}, self(), state)
    assert_receive {:"$gen_cast", {:send_ack_with_receipt, {_pid, second_ref}, %{message_id: [^third]}}}

    receipt = {:ok, %Binary.CommandAckResponse{}}
    assert {:noreply, state, :infinity} = Worker.handle_info({first_ref, receipt}, state)
    assert {:noreply, _state, {:continue, :finish_drain}} = Worker.handle_info({second_ref, receipt}, state)
  end

  test "leaves the rest of a broker batch unread if the segment is revoked during a callback" do
    gate = :atomics.new(1, [])

    state = %{
      reporting_state()
      | acks: Ack.new(ack_type: :cumulative),
        stream_gate: gate,
        callback_module: RevokingCallback,
        callback_state: {self(), gate}
    }

    payload = batch_payload(["first", "second"])
    assert {:noreply, state} = Worker.handle_info(delivery(:NONE, payload, num_messages_in_batch: 2), state)

    assert_receive {:handled, "first"}
    refute_received {:handled, "second"}
    assert state.stream_pending == %{}

    assert_receive {:"$gen_cast", {:send_ack_with_receipt, {_pid, _ref}, %{message_id: [%{entryId: 0}]}}}
  end

  test "stops a stream at an explicit callback failure before acknowledging a later batch message" do
    for ack_type <- [:cumulative, :individual] do
      state = %{
        reporting_state()
        | acks: Ack.new(ack_type: ack_type),
          stream_gate: :atomics.new(1, []),
          callback_module: FailingCallback
      }

      payload = batch_payload(["first", "second"])

      assert {:stop, {:stream_delivery_failed, :processing_failed}, _state} =
               Worker.handle_info(delivery(:NONE, payload, num_messages_in_batch: 2), state)

      refute_received {:handled, _message}
      refute_received {:"$gen_cast", {:send_ack_with_receipt, _, _}}
    end
  end

  test "negatively acknowledging a pending stream delivery fails the worker even while draining" do
    pending = %Binary.MessageIdData{ledgerId: 1, entryId: 2}
    acknowledged = %{pending | entryId: 1}

    state = %{
      reporting_state()
      | stream_gate: :atomics.new(1, []),
        stream_pending: %{Ack.cursor_position(pending) => {0, pending}},
        draining?: true
    }

    assert {:reply, :ok, ^state} = Worker.handle_call({:nack, [acknowledged]}, self(), state)

    assert {:stop, {:stream_delivery_failed, :nack}, :ok, ^state} =
             Worker.handle_call({:nack, [pending]}, self(), state)
  end

  test "returns not found when a deferred ack or nack reaches a retired worker" do
    worker = spawn(fn -> :ok end)
    ref = Process.monitor(worker)
    assert_receive {:DOWN, ^ref, :process, ^worker, _reason}
    assert {:error, :not_found} = Pulsar.StreamConsumer.ack(worker, %Binary.MessageIdData{})
    assert {:error, :not_found} = Pulsar.StreamConsumer.nack(worker, %Binary.MessageIdData{})
  end

  test "returns not found when a pending stream ack or nack loses its worker" do
    for acknowledge <- [&Pulsar.StreamConsumer.ack/2, &Pulsar.StreamConsumer.nack/2] do
      worker =
        spawn(fn ->
          receive do
            {:"$gen_call", _from, _request} -> exit(:broker_crashed)
          end
        end)

      assert {:error, :not_found} = acknowledge.(worker, %Binary.MessageIdData{})
    end
  end

  test "preserves an exception raised while handling a stream acknowledgement" do
    exception = ArgumentError.exception("invalid message id")

    worker =
      spawn(fn ->
        receive do
          {:"$gen_call", _from, _request} -> exit({exception, []})
        end
      end)

    assert {{^exception, []}, {GenServer, :call, _}} =
             catch_exit(Pulsar.StreamConsumer.nack(worker, %Binary.MessageIdData{}))
  end

  test "omits deliveries and callback state from stream failure reports" do
    status = %{
      message: {:broker_message, "payload"},
      state: %{callback_state: "private state"},
      log: ["previous delivery"],
      reason: {:stream_delivery_failed, :rejected}
    }

    assert Worker.format_status(status) == %{status | message: :redacted, state: :redacted, log: []}
  end

  test "reports protocol-invalid messages from the worker" do
    handler = {__MODULE__, :protocol_invalid, self()}
    event = [:pulsar, :consumer, :message, :invalid]
    :ok = :telemetry.attach(handler, event, &__MODULE__.forward/4, self())
    on_exit(fn -> :telemetry.detach(handler) end)

    command = %Binary.CommandMessage{message_id: %Binary.MessageIdData{ledgerId: 1, entryId: 2}}
    invalid_delivery = {:broker_message, {:invalid, command, <<"invalid">>, :checksum_mismatch}}

    assert {:noreply, _state} = Worker.handle_info(invalid_delivery, reporting_state())

    assert_received {:telemetry, %{count: 1}, %{reason: :checksum_mismatch} = metadata}
    assert metadata.decompression_reason == nil
    assert metadata.topic == "persistent://public/default/orders-partition-2"

    assert_received {:invalid, invalid}
    refute Pulsar.Message.valid?(invalid)
    assert invalid.validation_error == :checksum_mismatch

    # Nothing could be decoded, so it carries the bytes as they arrived and no metadata.
    assert invalid.payload == <<"invalid">>
    assert invalid.raw.metadata == nil
    assert invalid.message_id == command.message_id
  end

  describe "a batch whose framing cannot be read" do
    setup do
      payload = <<"not two framed messages">>
      delivery = delivery(:NONE, payload, num_messages_in_batch: 2)

      {:ok, delivery: delivery, payload: payload}
    end

    test "reaches handle_invalid_message/2 with the decompressed entry bytes", ctx do
      assert {:noreply, _state} = Worker.handle_info(ctx.delivery, reporting_state())

      assert_received {:invalid, invalid}
      refute_received {:handled, _message}
      assert invalid.validation_error == :batch_deserialization_failed
      assert invalid.payload == ctx.payload
      assert Pulsar.Message.num_broker_messages(invalid) == 2
    end

    test "acknowledges it with the protocol's batch deserialization error", ctx do
      Worker.handle_info(ctx.delivery, reporting_state())

      assert_received {:"$gen_cast", {:send_command, %Binary.CommandAck{} = ack}}
      assert ack.validation_error == :BatchDeSerializeError
    end

    test "rejects a batch that ends before its advertised message count" do
      payload = batch_payload(["only one"])
      delivery = delivery(:NONE, payload, num_messages_in_batch: 2)

      assert {:noreply, _state} = Worker.handle_info(delivery, reporting_state())
      assert_received {:invalid, %{validation_error: :batch_deserialization_failed}}
      refute_received {:handled, _message}
    end

    test "rejects trailing bytes after the advertised batch" do
      payload = batch_payload(["first", "second"]) <> "trailing"
      delivery = delivery(:NONE, payload, num_messages_in_batch: 2)

      assert {:noreply, _state} = Worker.handle_info(delivery, reporting_state())
      assert_received {:invalid, %{validation_error: :batch_deserialization_failed}}
      refute_received {:handled, _message}
    end

    test "rejects malformed framing in an explicitly marked one-message batch" do
      payload = "malformed batch"
      delivery = delivery(:NONE, payload, num_messages_in_batch: 1)

      assert {:noreply, _state} = Worker.handle_info(delivery, reporting_state())
      assert_received {:invalid, %{validation_error: :batch_deserialization_failed}}
      refute_received {:handled, _message}
    end

    test "does not batch-parse an ordinary message" do
      payload = "ordinary payload"
      delivery = delivery(:NONE, payload, [])

      assert {:noreply, _state} = Worker.handle_info(delivery, reporting_state())
      assert_received {:handled, %{payload: ^payload}}
      refute_received {:invalid, _message}
    end
  end

  describe "a payload that cannot be decompressed" do
    test "rejects a zlib dictionary request and continues processing messages" do
      payload = "dictionary-compressed payload"
      compressor = :zlib.open()

      compressed =
        try do
          :ok = :zlib.deflateInit(compressor)
          :zlib.deflateSetDictionary(compressor, "dictionary-compressed")
          compressor |> :zlib.deflate(payload, :finish) |> IO.iodata_to_binary()
        after
          :zlib.close(compressor)
        end

      state = reporting_state()
      message = delivery(:ZLIB, compressed, uncompressed_size: byte_size(payload))
      assert {:noreply, state} = Worker.handle_info(message, state)
      assert_received {:invalid, %{validation_error: :decompression_failed}}
      refute_received {:handled, _}

      message = delivery(:ZLIB, :zlib.compress(payload), uncompressed_size: byte_size(payload))
      assert {:noreply, _state} = Worker.handle_info(message, state)
      assert_received {:handled, %{payload: ^payload}}
    end

    test "rejects a truncated zlib checksum" do
      payload = "hello compressed world"
      compressed = :zlib.compress(payload)
      state = reporting_state()

      for missing <- 1..4 do
        truncated = binary_part(compressed, 0, byte_size(compressed) - missing)
        message = delivery(:ZLIB, truncated, uncompressed_size: byte_size(payload))
        assert {:noreply, _state} = Worker.handle_info(message, state)
        assert_received {:invalid, %{validation_error: :decompression_failed}}
        refute_received {:handled, _}
      end

      message = delivery(:ZLIB, compressed, uncompressed_size: byte_size(payload))
      assert {:noreply, _state} = Worker.handle_info(message, state)
      assert_received {:handled, %{payload: ^payload}}
      refute_received {:invalid, _}
    end

    test "decodes concatenated zstd frames, including skippable and RLE blocks" do
      # A three-byte RLE output has a one-byte block body (RFC 8878).
      rle = <<0xFD2FB528::little-32, 0x20, 3, 27::little-24, ?a>>
      skip = <<0x184D2A50::little-32, 3::little-32, "tag">>
      second = IO.iodata_to_binary(:zstd.compress("second", %{checksumFlag: true}))
      compressed = skip <> rle <> second <> skip
      state = reporting_state()

      assert {:noreply, _state} = Worker.handle_info(delivery(:ZSTD, compressed, uncompressed_size: 9), state)
      assert_received {:handled, %{payload: "aaasecond"}}
      refute_received {:invalid, _}
    end

    test "rejects a corrupt zstd checksum even when the complete trailer is present" do
      compressed = IO.iodata_to_binary(:zstd.compress("payload", %{checksumFlag: true}))
      size = byte_size(compressed) - 1
      <<prefix::binary-size(^size), last>> = compressed
      corrupt = <<prefix::binary, Bitwise.bxor(last, 1)>>

      assert {:noreply, _state} = Worker.handle_info(delivery(:ZSTD, corrupt, uncompressed_size: 7), reporting_state())
      assert_received {:invalid, %{validation_error: :decompression_failed}}
      refute_received {:handled, _}
    end

    for compression <- [:ZLIB, :LZ4, :ZSTD, :SNAPPY] do
      test "reaches handle_invalid_message/2 under #{compression}" do
        # Declared large enough that every codec here rejects these bytes for being undecodable
        # rather than for promising more output than the message claimed.
        delivery = delivery(unquote(compression), <<"not a compressed frame">>, uncompressed_size: 4096)

        assert {:noreply, _state} = Worker.handle_info(delivery, reporting_state())

        assert_received {:invalid, invalid}
        refute_received {:handled, _message}

        assert invalid.validation_error == :decompression_failed
      end
    end

    for compression <- [:ZLIB, :LZ4, :ZSTD, :SNAPPY] do
      test "refuses a #{compression} payload that expands past the size the message declared" do
        handler = {__MODULE__, :over_limit, self()}
        event = [:pulsar, :consumer, :message, :invalid]
        :ok = :telemetry.attach(handler, event, &__MODULE__.forward/4, self())
        on_exit(fn -> :telemetry.detach(handler) end)

        bomb = compress(unquote(compression), :binary.copy(<<0>>, 8_000_000))
        delivery = delivery(unquote(compression), bomb, uncompressed_size: 1024)

        assert {:noreply, _state} = Worker.handle_info(delivery, reporting_state())

        assert_received {:invalid, _invalid}
        refute_received {:handled, _message}

        expected = if unquote(compression) == :LZ4, do: :decompression_error, else: :uncompressed_size_over_limit
        assert_received {:telemetry, %{count: 1}, %{decompression_reason: ^expected}}
      end
    end

    test "reports a payload stopped at the limit as a size corruption" do
      bomb = compress(:ZSTD, :binary.copy(<<0>>, 8_000_000))

      assert {:noreply, _state} = Worker.handle_info(delivery(:ZSTD, bomb, uncompressed_size: 1024), reporting_state())

      assert_received {:invalid, invalid}
      assert invalid.validation_error == :uncompressed_size_corruption
      assert_received {:"$gen_cast", {:send_command, %Binary.CommandAck{validation_error: :UncompressedSizeCorruption}}}
    end

    test "holds a message that declared no size to an empty payload" do
      state = reporting_state()

      assert {:noreply, _state} =
               Worker.handle_info(delivery(:ZSTD, :zstd.compress("payload"), uncompressed_size: 0), state)

      assert_received {:invalid, %{validation_error: :uncompressed_size_corruption}}
      refute_received {:handled, _message}

      empty = <<0xFD2FB528::little-32, 0x20, 0, 1::little-24>>
      assert {:noreply, _state} = Worker.handle_info(delivery(:ZSTD, empty, uncompressed_size: 0), state)
      assert_received {:handled, %{payload: <<>>}}
    end

    # CompressionType has no sixth value; this is the worker surviving one anyway.
    test "reaches it under a codec this client does not know" do
      delivery = delivery(9, <<"compressed by something else">>, uncompressed_size: 64)

      assert {:noreply, _state} = Worker.handle_info(delivery, reporting_state())

      assert_received {:invalid, invalid}
      assert invalid.validation_error == :decompression_failed
    end

    test "reaches it when the payload decompresses to the wrong size" do
      delivery = delivery(:ZLIB, :zlib.compress(<<"first ">>) <> :zlib.compress(<<"second">>), uncompressed_size: 12)
      assert {:noreply, _state} = Worker.handle_info(delivery, reporting_state())

      assert_received {:invalid, invalid}
      assert invalid.validation_error == :uncompressed_size_corruption
    end

    test "keeps the compressed bytes and the metadata it arrived with" do
      delivery = delivery(:ZSTD, <<"garbage">>, uncompressed_size: 64)

      Worker.handle_info(delivery, reporting_state())

      assert_received {:invalid, invalid}

      assert invalid.payload == <<"garbage">>
      assert Pulsar.Message.producer_name(invalid) == "orders-producer"
    end

    test "acknowledges it as the protocol's DecompressionError" do
      delivery = delivery(:ZSTD, <<"garbage">>, uncompressed_size: 64)

      Worker.handle_info(delivery, reporting_state())

      assert_received {:"$gen_cast", {:send_command, %Binary.CommandAck{} = ack}}
      assert ack.validation_error == :DecompressionError
    end

    test "acknowledges an output-size mismatch as UncompressedSizeCorruption" do
      delivery = delivery(:ZLIB, :zlib.compress(<<"first ">>) <> :zlib.compress(<<"second">>), uncompressed_size: 12)

      Worker.handle_info(delivery, reporting_state())

      assert_received {:"$gen_cast", {:send_command, %Binary.CommandAck{} = ack}}
      assert ack.validation_error == :UncompressedSizeCorruption
    end

    test "credits every message of an undecompressable batch to the flow window" do
      delivery = delivery(:ZSTD, <<"garbage">>, uncompressed_size: 64, num_messages_in_batch: 5)

      {:noreply, state} = Worker.handle_info(delivery, reporting_state())

      assert state.flow_outstanding_permits == 95

      assert_received {:invalid, invalid}
      assert Pulsar.Message.num_broker_messages(invalid) == 5
    end

    test "reports the codec's reason in telemetry" do
      handler = {__MODULE__, :size_mismatch, self()}
      event = [:pulsar, :consumer, :message, :invalid]
      :ok = :telemetry.attach(handler, event, &__MODULE__.forward/4, self())
      on_exit(fn -> :telemetry.detach(handler) end)
      delivery = delivery(:ZLIB, :zlib.compress(<<"first ">>) <> :zlib.compress(<<"second">>), uncompressed_size: 12)
      Worker.handle_info(delivery, reporting_state())

      assert_received {:telemetry, %{count: 1}, metadata}
      assert metadata.reason == :uncompressed_size_corruption
      assert metadata.decompression_reason == :uncompressed_size_mismatch
    end

    test "reports decompression failures through the invalid-message event" do
      handler = {__MODULE__, :invalid_message, self()}
      event = [:pulsar, :consumer, :message, :invalid]
      :ok = :telemetry.attach(handler, event, &__MODULE__.forward/4, self())
      on_exit(fn -> :telemetry.detach(handler) end)

      Worker.handle_info(delivery(:ZSTD, <<"garbage">>, uncompressed_size: 64), reporting_state())

      assert_received {:telemetry, %{count: 1}, %{reason: :decompression_failed} = metadata}
      assert metadata.decompression_reason == :decompression_error
      assert metadata.topic == "persistent://public/default/orders-partition-2"
    end

    test "decodes a zstd payload larger than one decompression round" do
      payload = :binary.copy(<<"abcdefgh">>, 262_144)
      delivery = delivery(:ZSTD, :zstd.compress(payload), uncompressed_size: byte_size(payload))

      assert {:noreply, _state} = Worker.handle_info(delivery, reporting_state())

      assert_received {:handled, message}
      assert message.payload == payload
    end

    test "decodes a frame produced by libzstd independently of OTP" do
      # libzstd 1.5.5, ZSTD_compress at level 3 (not generated by the decoder under test).
      compressed =
        Base.decode16!(
          "28B52FFD202A51010048656C6C6F2066726F6D20616E2065787465726E616C205A7374616E646172642070726F647563657221"
        )

      payload = "Hello from an external Zstandard producer!"
      message = delivery(:ZSTD, compressed, uncompressed_size: byte_size(payload))

      assert {:noreply, _state} = Worker.handle_info(message, reporting_state())
      assert_received {:handled, %{payload: ^payload}}
      refute_received {:invalid, _message}
    end

    test "rejects a zstd frame truncated before producing its declared output" do
      compressed = IO.iodata_to_binary(:zstd.compress("a truncated payload"))
      truncated = binary_part(compressed, 0, div(byte_size(compressed), 2))
      message = delivery(:ZSTD, truncated, uncompressed_size: 19)

      assert {:noreply, _state} = Worker.handle_info(message, reporting_state())
      assert_received {:invalid, %{validation_error: :uncompressed_size_corruption}}
      refute_received {:handled, _message}
    end

    test "rejects zstd output whose size differs from the metadata" do
      compressed = :zstd.compress("payload")
      message = delivery(:ZSTD, compressed, uncompressed_size: 8)

      assert {:noreply, _state} = Worker.handle_info(message, reporting_state())
      assert_received {:invalid, %{validation_error: :uncompressed_size_corruption}}
      refute_received {:handled, _message}
    end

    test "decodes a zstd frame without a content size" do
      payload = :binary.copy("streamed payload", 10_000)
      compressed = :zstd.compress(payload, %{contentSizeFlag: false})
      message = delivery(:ZSTD, compressed, uncompressed_size: byte_size(payload))

      assert {:noreply, _state} = Worker.handle_info(message, reporting_state())
      assert_received {:handled, %{payload: ^payload}}
      refute_received {:invalid, _message}
    end

    test "accepts an empty zstd payload without a frame" do
      assert {:noreply, _state} = Worker.handle_info(delivery(:ZSTD, <<>>, uncompressed_size: 0), reporting_state())
      assert_received {:handled, %{payload: <<>>}}
      refute_received {:invalid, _message}
    end

    test "decodes an empty zstd payload" do
      # Standard empty frame, generated by libzstd 1.5.5 at level 3.
      compressed = Base.decode16!("28B52FFD2000010000")
      delivery = delivery(:ZSTD, compressed, uncompressed_size: 0)

      assert {:noreply, _state} = Worker.handle_info(delivery, reporting_state())

      assert_received {:handled, message}
      assert message.payload == <<>>
      assert Pulsar.Message.valid?(message)
    end

    test "a payload that does decompress is delivered as usual" do
      delivery = delivery(:ZSTD, :zstd.compress(<<"the real payload">>), uncompressed_size: 16)

      assert {:noreply, _state} = Worker.handle_info(delivery, reporting_state())

      assert_received {:handled, message}
      refute_received {:invalid, _message}

      assert message.payload == "the real payload"
      assert Pulsar.Message.valid?(message)
    end
  end

  describe "chunks that were compressed one by one" do
    # A pre-3.0 producer split the payload and then compressed each chunk, recording that
    # chunk's own uncompressed size and the message's uncompressed total. zlib reads the
    # reassembled streams as the first of them, which is the size the chunk recorded.
    setup do
      chunks =
        for plain <- [<<"first ">>, <<"second">>] do
          {:zlib.compress(plain), uncompressed_size: byte_size(plain), total_chunk_msg_size: byte_size(@chunked)}
        end

      {:ok, chunks: chunks, assembled: Enum.map_join(chunks, fn {payload, _opts} -> payload end)}
    end

    test "reach handle_invalid_message/2 assembled and still compressed", context do
      {:noreply, _state} = deliver_chunks(context.chunks)

      assert_received {:invalid, invalid}
      refute_received {:handled, _message}

      assert invalid.validation_error == :uncompressed_size_corruption
      assert invalid.payload == context.assembled
      assert Pulsar.Message.complete?(invalid)
    end

    test "credit one permit per chunk to the flow window", context do
      {:noreply, state} = deliver_chunks(context.chunks)

      assert state.flow_outstanding_permits == 98

      assert_received {:invalid, invalid}
      assert Pulsar.Message.num_broker_messages(invalid) == 2
    end

    test "are delivered as usual when the producer compressed the whole message" do
      compressed = :zlib.compress(@chunked)
      half = div(byte_size(compressed), 2)
      <<first::binary-size(^half), second::binary>> = compressed

      # 3.0 compresses before splitting, so every chunk repeats the whole message's
      # uncompressed size and the compressed total.
      opts = [uncompressed_size: byte_size(@chunked), total_chunk_msg_size: byte_size(compressed)]

      {:noreply, _state} = deliver_chunks([{first, opts}, {second, opts}])

      assert_received {:handled, message}
      refute_received {:invalid, _message}

      assert message.payload == @chunked
    end

    test "acknowledge the assembled message with the configured cumulative type" do
      compressed = :zlib.compress(@chunked)
      half = div(byte_size(compressed), 2)
      <<first::binary-size(^half), second::binary>> = compressed
      opts = [uncompressed_size: byte_size(@chunked), total_chunk_msg_size: byte_size(compressed)]

      state =
        struct(reporting_state(),
          subscription_type: :failover,
          max_pending_chunked_messages: 10,
          acks: Ack.new(ack_type: :cumulative)
        )

      {:noreply, _state} = deliver_chunks([{first, opts}, {second, opts}], state)

      assert_received {:"$gen_cast", {:send_command, %Binary.CommandAck{ack_type: :Cumulative}}}
    end

    test "rejects independently compressed chunks even when their sizes collide" do
      chunk = :binary.copy(<<"a">>, 11)
      compressed = :zlib.compress(chunk)
      opts = [uncompressed_size: byte_size(chunk), total_chunk_msg_size: byte_size(chunk) * 2]

      {:noreply, _state} = deliver_chunks([{compressed, opts}, {compressed, opts}])

      assert_received {:invalid, invalid}
      refute_received {:handled, _message}
      assert invalid.validation_error == :decompression_failed
    end

    test "uses chunk zero metadata when chunks arrive out of order" do
      compressed = :zlib.compress(@chunked)
      half = div(byte_size(compressed), 2)
      <<first::binary-size(^half), second::binary>> = compressed
      canonical = [uncompressed_size: byte_size(@chunked), total_chunk_msg_size: byte_size(compressed)]
      inconsistent = [uncompressed_size: 1, total_chunk_msg_size: byte_size(compressed)]
      state = struct(reporting_state(), max_pending_chunked_messages: 10)

      {:noreply, state} = Worker.handle_info(chunk_delivery(1, second, inconsistent), state)
      {:noreply, _state} = Worker.handle_info(chunk_delivery(0, first, canonical), state)

      assert_received {:handled, message}
      assert message.payload == @chunked
    end
  end

  test "a chunked message counted complete without its first chunk is invalid, not a crash" do
    state = struct(reporting_state(), max_pending_chunked_messages: 10)

    {:noreply, state} = Worker.handle_info(chunk_delivery(1, :zlib.compress(<<"second">>), []), state)
    {:noreply, _state} = Worker.handle_info(chunk_delivery(2, :zlib.compress(<<"third">>), []), state)

    assert_received {:invalid, invalid}
    refute_received {:handled, _message}

    assert invalid.validation_error == :uncompressed_size_corruption
  end

  defp deliver_chunks(chunks) do
    deliver_chunks(chunks, struct(reporting_state(), max_pending_chunked_messages: 10))
  end

  defp deliver_chunks(chunks, state) do
    chunks
    |> Enum.with_index()
    |> Enum.reduce({:noreply, state}, fn {{payload, opts}, chunk_id}, {:noreply, acc} ->
      Worker.handle_info(chunk_delivery(chunk_id, payload, opts), acc)
    end)
  end

  test "charges each chunk as it arrives without charging the assembled message again" do
    compressed = :zlib.compress(@chunked)
    half = div(byte_size(compressed), 2)
    <<first::binary-size(^half), second::binary>> = compressed
    opts = [uncompressed_size: byte_size(@chunked), total_chunk_msg_size: byte_size(compressed)]
    state = struct(reporting_state(), max_pending_chunked_messages: 10)

    assert {:noreply, state} = Worker.handle_info(chunk_delivery(0, first, opts), state)
    assert state.flow_outstanding_permits == 99
    refute_received {:handled, _message}

    assert {:noreply, state} = Worker.handle_info(chunk_delivery(1, second, opts), state)
    assert state.flow_outstanding_permits == 98
    assert_received {:handled, %{payload: @chunked}}
  end

  test "does not charge an evicted incomplete message after charging its chunks" do
    state = struct(reporting_state(), max_pending_chunked_messages: 1)

    assert {:noreply, state} =
             Worker.handle_info(
               chunk_delivery(0, "first", uuid: "first", num_chunks_from_msg: 3),
               state
             )

    assert state.flow_outstanding_permits == 99

    assert {:noreply, state} =
             Worker.handle_info(
               chunk_delivery(0, "second", uuid: "second", num_chunks_from_msg: 3),
               state
             )

    assert state.flow_outstanding_permits == 98
    assert_receive {:broker_message, incomplete_delivery}

    assert {:noreply, state} = Worker.handle_info({:broker_message, incomplete_delivery}, state)
    assert state.flow_outstanding_permits == 98
    assert_received {:invalid, %{chunk_metadata: %{error: :queue_full, uuid: "first"}}}
  end

  describe "a chunked message that never completes" do
    setup do
      handler = {__MODULE__, :chunk_expired, self()}
      event = [:pulsar, :consumer, :chunk, :expired]
      :ok = :telemetry.attach(handler, event, &__MODULE__.forward/4, self())
      on_exit(fn -> :telemetry.detach(handler) end)

      # Two of the three chunks arrived, and the third never will.
      state =
        struct(reporting_state(),
          max_pending_chunked_messages: 10,
          expire_incomplete_chunked_message_after: 100,
          chunk_cleanup_interval: false
        )

      {:noreply, state} = Worker.handle_info(chunk_delivery(0, "first ", num_chunks_from_msg: 3), state)
      {:noreply, state} = Worker.handle_info(chunk_delivery(1, "second", num_chunks_from_msg: 3), state)

      assert map_size(state.chunked_message_contexts) == 1

      {:ok, state: state}
    end

    test "is dropped once it has been waiting longer than it is given", ctx do
      aged = age(ctx.state, 200)

      {:noreply, state} = Worker.handle_info(:cleanup_expired_chunks, aged)

      assert state.chunked_message_contexts == %{}
    end

    test "reports what it was holding when it goes", ctx do
      {:noreply, _state} = Worker.handle_info(:cleanup_expired_chunks, age(ctx.state, 200))

      assert_received {:telemetry, measurements, metadata}
      assert measurements.received_chunks == 2
      assert metadata.uuid == "orders-producer-1"
    end

    test "reaches handle_invalid_message/2 and acknowledges its intact chunks normally", ctx do
      {:noreply, _state} = Worker.handle_info(:cleanup_expired_chunks, age(ctx.state, 200))
      assert_receive {:broker_message, incomplete_delivery}

      assert {:noreply, _state} =
               Worker.handle_info({:broker_message, incomplete_delivery}, ctx.state)

      assert_received {:invalid, invalid}
      refute_received {:handled, _message}
      assert invalid.validation_error == :incomplete_chunked_message
      assert invalid.chunk_metadata.error == :expired

      assert_received {:"$gen_cast", {:send_command, %Binary.CommandAck{} = ack}}
      assert ack.validation_error == nil
      assert length(ack.message_id) == 2
    end

    test "does not charge or refill for an expired incomplete message after charging its chunks", ctx do
      assert ctx.state.flow_outstanding_permits == 98
      state = %{ctx.state | flow_threshold: 98, flow_refill: 1}

      assert {:noreply, state} = Worker.handle_info(:cleanup_expired_chunks, age(state, 200))
      assert state.flow_outstanding_permits == 98
      assert_receive {:broker_message, incomplete_delivery}

      assert {:noreply, state} = Worker.handle_info({:broker_message, incomplete_delivery}, state)
      assert state.flow_outstanding_permits == 98
      refute_received {:"$gen_cast", {:send_command, %Binary.CommandFlow{}}}
    end

    test "is left alone while it still has time", ctx do
      {:noreply, state} = Worker.handle_info(:cleanup_expired_chunks, age(ctx.state, 10))

      assert map_size(state.chunked_message_contexts) == 1
      refute_received {:telemetry, _measurements, _metadata}
    end
  end

  describe "reaching the end of a terminated topic" do
    test "keeps consuming by default" do
      state = %{worker_state() | callback_state: :unchanged, ready: true}

      assert {:noreply, ^state} = Worker.handle_info({:broker_message, %Binary.CommandReachedEndOfTopic{}}, state)
    end

    test "waits out its startup delay by timer rather than sleeping through it" do
      state = worker_state()

      # Returning leaves it reading its mailbox, which is what lets it be shut down at all.
      assert {:noreply, ^state} = Worker.handle_continue({:startup_delay, 30, 0, []}, state)
      assert_receive {:subscribe_now, []}, 500
    end

    test "tells the callback, carries its state on, and keeps running" do
      state = %{worker_state() | callback_module: EndOfTopicCallback, callback_state: :started, ready: true}

      assert {:noreply, carried} =
               Worker.handle_info({:broker_message, %Binary.CommandReachedEndOfTopic{}}, state)

      assert carried.callback_state == :drained
    end

    test "keeps a drained segment of a scalable topic from the callback, which goes on running" do
      state = %{
        worker_state()
        | callback_module: EndOfTopicCallback,
          callback_state: :started,
          ready: true,
          segment: 0,
          partition: nil
      }

      assert {:noreply, ^state} = Worker.handle_info({:broker_message, %Binary.CommandReachedEndOfTopic{}}, state)
    end
  end

  # Winds every pending context back, so the sweep sees one that has been waiting `ms`.
  defp age(state, ms) do
    contexts =
      Map.new(state.chunked_message_contexts, fn {uuid, ctx} ->
        {uuid, %{ctx | created_at: ctx.created_at - ms}}
      end)

    %{state | chunked_message_contexts: contexts}
  end
end
