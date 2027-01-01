defmodule Pulsar.Consumer.WorkerTest do
  @moduledoc false
  use ExUnit.Case, async: true

  import ExUnit.CaptureLog

  alias Pulsar.Consumer.Ack
  alias Pulsar.Consumer.AckBuffer
  alias Pulsar.Consumer.Worker
  alias Pulsar.Protocol.Binary.Pulsar.Proto, as: Binary
  alias Pulsar.Test.Support.BrokerStub
  alias Pulsar.Test.Support.Delivery
  alias Pulsar.Test.Support.Flow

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

    def handle_info(message, pid) do
      send(pid, {:handled_info, message})
      {:noreply, pid}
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

  defmodule ContinuationCallback do
    @moduledoc false
    use Pulsar.Consumer.Callback

    def handle_message(_message, state), do: {:ok, state}

    def handle_info(:later, state), do: {:noreply, state, {:continue, :later}}
    def handle_continue(:later, state), do: {:noreply, {:continued, state}}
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
      callback_module: Callback,
      init_args: :args,
      ack_buffer: AckBuffer.new(ack_buffer_size: 1, ack_flush_interval_ms: 100)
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

  defp sent_ack do
    assert_received {:"$gen_cast", {:send_frame, frame}}
    assert {:ok, %Binary.CommandAck{} = ack} = Pulsar.Protocol.decode(frame)
    assert Pulsar.Protocol.encode(ack) == frame
    ack
  end

  defp sent_flow do
    assert_received {:"$gen_cast", {:send_frame, frame}}

    case Pulsar.Protocol.decode(frame) do
      {:ok, %Binary.CommandAck{}} ->
        sent_flow()

      {:ok, %Binary.CommandFlow{} = flow} ->
        assert Pulsar.Protocol.encode(flow) == frame
        flow
    end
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

    {:broker_message, Delivery.message(command, metadata, IO.iodata_to_binary(payload))}
  end

  defp batch_payload(payloads) do
    payloads
    |> Enum.map(fn payload ->
      metadata = Binary.SingleMessageMetadata.encode(%Binary.SingleMessageMetadata{payload_size: byte_size(payload)})
      <<byte_size(metadata)::32, metadata::binary, payload::binary>>
    end)
    |> IO.iodata_to_binary()
  end

  # The chunks of a message are entries of their own.
  defp chunk_delivery(chunk_id, payload, opts) do
    {:broker_message, {command, rest}} =
      delivery(:ZLIB, payload, [uuid: "orders-producer-1", chunk_id: chunk_id, num_chunks_from_msg: 2] ++ opts)

    {:broker_message, {put_in(command.message_id.entryId, chunk_id + 1), rest}}
  end

  describe "callback initialization" do
    test "hands the callback its resolved topic and subscription" do
      assert {:noreply, state} = Worker.handle_continue(:init_callback, worker_state())

      assert {:args, context} = state.callback_state
      assert state.init_args == nil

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

      assert {:noreply, state} = Worker.handle_continue(:init_callback, worker_state())
      assert state.ready
    end

    # After the worker is running, so a callback that refuses spends a restart rather than
    # failing Supervisor.start_child and leaving the controller retrying discovery forever.
    test "stops the worker when the callback refuses to initialize" do
      state = %{worker_state() | init_args: :refuse}
      assert {:stop, :init_refused, _state} = Worker.handle_continue(:init_callback, state)
    end

    test "a nil callback state remains initialized and receives delegated calls" do
      state = %{worker_state() | callback_module: LifecycleCallback, init_args: :nil_state}

      assert {:noreply, initialized} = Worker.handle_continue(:init_callback, state)
      assert initialized.ready
      assert initialized.callback_state == nil

      assert {:reply, nil, carried} = Worker.handle_call(:callback_state, self(), initialized)
      assert carried.callback_state == nil
    end

    test "tells the callback of an active consumer change that came before it was initialized" do
      state = %{worker_state() | callback_module: LifecycleCallback, init_args: :nil_state}
      change = {:broker_message, %Binary.CommandActiveConsumerChange{is_active: true}}

      assert {:noreply, withheld} = Worker.handle_info(change, state)
      assert {:stop, :normal, told} = Worker.handle_continue(:init_callback, withheld)
      assert told.callback_state == :active_state
      assert told.withheld_activity == nil
    end
  end

  test "hands a callback's {:continue, term} back to the callback's handle_continue/2" do
    state = %{worker_state() | callback_module: ContinuationCallback, callback_state: :started, ready: true}

    assert {:noreply, %{callback_state: :started} = informed, {:continue, {:callback, :later}}} =
             Worker.handle_info(:later, state)

    assert {:noreply, %{callback_state: {:continued, :started}}} = Worker.handle_continue({:callback, :later}, informed)
  end

  test "passes unrelated subscription messages through to an initialized callback" do
    state = reporting_state()

    for message <- [{:subscribe_now, :args}, {:retry_subscribe, :args, 100}, {:timeout, nil, {:subscribe, 0}}] do
      assert {:noreply, ^state} = Worker.handle_info(message, state)
      assert_received {:handled_info, ^message}
    end
  end

  test "waits for its own startup timer before subscribing" do
    state = worker_state()

    assert {:noreply, %{subscribe_timer: timer} = waiting} = Worker.handle_continue({:startup_delay, 30, 0}, state)

    for message <- [
          :subscribe_now,
          {:subscribe_now, :args},
          {:retry_subscribe, 0},
          {:retry_subscribe, :args, 100},
          {:timeout, make_ref(), {:subscribe, 0}}
        ] do
      assert {:noreply, ^waiting} = Worker.handle_info(message, waiting)
    end

    assert_receive {:timeout, ^timer, {:subscribe, 0}}, 500
  end

  describe "a consumer starting at a message id or timestamp" do
    test "closes its consumer and subscribes again after a wait when the broker refuses its seek" do
      refusal = {:error, {:UnknownError, "Failed to reset subscription"}}
      broker = start_supervised!({BrokerStub, {self(), requests: %{Binary.CommandSeek => refusal}}})
      state = %{worker_state() | consumer_id: 7, broker_pid: broker, start_message_id: {3, 4}}

      assert {:noreply, %Worker{broker_pid: nil, subscribe_timer: timer}} =
               Worker.handle_continue({:seek_subscription, 0}, state)

      assert_receive {:broker_request, %Binary.CommandSeek{consumer_id: 7}}
      assert_receive {:broker_request, %Binary.CommandCloseConsumer{consumer_id: 7}}
      assert_receive {:broker_cast, {:forget_consumer, 7}}
      assert_receive {:timeout, ^timer, {:subscribe, _wait}}, 500
    end

    test "waits longer each time the broker refuses its seek again" do
      refusal = {:error, {:UnknownError, "Failed to reset subscription"}}
      broker = start_supervised!({BrokerStub, {self(), requests: %{Binary.CommandSeek => refusal}}})
      state = %{worker_state() | consumer_id: 7, broker_pid: broker, start_message_id: {3, 4}}

      {:noreply, %Worker{subscribe_timer: timer}} = Worker.handle_continue({:seek_subscription, 1_000}, state)

      assert :erlang.cancel_timer(timer) > 1_000
    end

    test "does not stop on the close the broker sent before refusing its seek" do
      refusal = {:error, {:UnknownError, "Failed to reset subscription"}}
      broker = start_supervised!({BrokerStub, {self(), requests: %{Binary.CommandSeek => refusal}}})
      state = %{worker_state() | consumer_id: 7, broker_pid: broker, start_message_id: {3, 4}}

      {:noreply, retrying} = Worker.handle_continue({:seek_subscription, 0}, state)

      assert {:noreply, ^retrying} =
               Worker.handle_info({:broker_message, %Binary.CommandCloseConsumer{consumer_id: 7}}, retrying)
    end

    test "keeps its consumer registered with the connection when the broker refuses to close it" do
      requests = %{
        Binary.CommandSeek => {:error, {:UnknownError, "Failed to reset subscription"}},
        Binary.CommandCloseConsumer => {:error, {:ServiceNotReady, "Consumer is busy"}}
      }

      broker = start_supervised!({BrokerStub, {self(), requests: requests}})
      state = %{worker_state() | consumer_id: 7, broker_pid: broker, start_message_id: {3, 4}}

      assert {:noreply, %Worker{broker_pid: nil}} = Worker.handle_continue({:seek_subscription, 0}, state)
      assert_receive {:broker_request, %Binary.CommandCloseConsumer{consumer_id: 7}}
      refute_received {:broker_cast, {:forget_consumer, 7}}
    end

    test "closes its consumer and subscribes again after a wait when no close follows its seek" do
      broker = start_supervised!({BrokerStub, self()})
      state = %{worker_state() | consumer_id: 7, broker_pid: broker}

      assert {:noreply, %Worker{broker_pid: nil, subscribe_timer: timer}} =
               Worker.handle_continue({:resubscribe, 0}, state)

      assert_receive {:broker_request, %Binary.CommandCloseConsumer{consumer_id: 7}}
      assert_receive {:timeout, ^timer, {:subscribe, _wait}}, 500
    end

    test "subscribes again after a wait when the broker refuses the subscribe that follows its seek" do
      refusal = {:error, {:ServiceNotReady, "Subscription is being fenced"}}
      broker = start_supervised!({BrokerStub, {self(), requests: %{Binary.CommandSubscribe => refusal}}})
      state = %{worker_state() | consumer_id: 7, broker_pid: broker, initial_position: :earliest}
      send(self(), {:broker_message, %Binary.CommandCloseConsumer{consumer_id: 7}})

      assert {:noreply, %Worker{broker_pid: nil, subscribe_timer: timer}} =
               Worker.handle_continue({:resubscribe, 0}, state)

      assert_receive {:broker_request, %Binary.CommandSubscribe{consumer_id: 7}}
      assert_receive {:timeout, ^timer, {:subscribe, _wait}}, 500
      refute_received {:broker_request, %Binary.CommandCloseConsumer{}}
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

    test "ignores the loss of a connection it is not subscribed through", %{state: state} do
      broker = spawn(fn -> :ok end)
      other = spawn(fn -> :ok end)
      retrying = %{state | broker_pid: nil}
      subscribed = %{state | broker_pid: broker}

      assert {:noreply, ^retrying} = Worker.handle_info({:EXIT, other, :broker_disconnected}, retrying)
      assert {:noreply, ^subscribed} = Worker.handle_info({:EXIT, other, :broker_disconnected}, subscribed)

      assert {:stop, :broker_disconnected, %{subscribed | ack_buffer: nil}} ==
               Worker.handle_info({:EXIT, broker, :broker_disconnected}, subscribed)
    end
  end

  describe "permits a batch overdrew" do
    setup do
      state = struct(reporting_state(), flow_outstanding_permits: 20, flow_threshold: 50, flow_refill: 50)
      payloads = for n <- 1..100, do: "message #{n}"

      {:ok, state: state, delivery: delivery(:NONE, batch_payload(payloads), num_messages_in_batch: 100)}
    end

    test "are paid back with the next automatic refill, so the broker holds permits again", ctx do
      {:noreply, state} = Worker.handle_info(ctx.delivery, ctx.state)

      assert %Binary.CommandFlow{messagePermits: 130} = sent_flow()
      assert state.flow_outstanding_permits == 50
    end

    test "are shown to a flow policy, which is granted exactly what it asks for", ctx do
      state = %{ctx.state | flow_policy: {Flow, :grant_fixed, [self(), 10]}}

      {:noreply, state} = Worker.handle_info(ctx.delivery, state)

      assert_received {:permits, %{consumed: 100, outstanding: -80}}
      assert %Binary.CommandFlow{messagePermits: 10} = sent_flow()
      assert state.flow_outstanding_permits == -70
    end

    test "stay owed after permits granted by hand, which are added as given", ctx do
      state = %{ctx.state | flow_policy: {Flow, :never, []}}
      {:noreply, state} = Worker.handle_info(ctx.delivery, state)

      {:reply, :ok, state} = Worker.handle_call({:send_flow, 10}, {self(), make_ref()}, state)

      assert %Binary.CommandFlow{messagePermits: 10} = sent_flow()
      assert state.flow_outstanding_permits == -70
    end

    test "do not take an automatic refill past what the broker accepts", ctx do
      state = %{ctx.state | flow_refill: 2_147_483_647}

      {:noreply, _state} = Worker.handle_info(ctx.delivery, state)

      assert %Binary.CommandFlow{messagePermits: 2_147_483_647} = sent_flow()
    end
  end

  test "reports protocol-invalid messages from the worker" do
    handler = {__MODULE__, :protocol_invalid, self()}
    event = [:pulsar, :consumer, :message, :invalid]
    :ok = :telemetry.attach(handler, event, &__MODULE__.forward/4, self())
    on_exit(fn -> :telemetry.detach(handler) end)

    command = %Binary.CommandMessage{consumer_id: 1, message_id: %Binary.MessageIdData{ledgerId: 1, entryId: 2}}
    invalid_delivery = {:broker_message, Delivery.corrupt(command, "invalid")}

    log = capture_log(fn -> assert {:noreply, _state} = Worker.handle_info(invalid_delivery, reporting_state()) end)
    assert log =~ "Message for consumer 1 failed validation: checksum_mismatch"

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

  test "charges an unreadable entry that came back partly acknowledged for what it still owes" do
    command = %Binary.CommandMessage{message_id: %Binary.MessageIdData{ledgerId: 1, entryId: 2}, ack_set: [0b1110]}
    invalid_delivery = {:broker_message, Delivery.corrupt(command, "invalid")}

    assert {:noreply, state} = Worker.handle_info(invalid_delivery, reporting_state())

    assert state.flow_outstanding_permits == 97
  end

  test "spends a permit on an invalid delivery, and refills the window it empties" do
    command = %Binary.CommandMessage{consumer_id: 1, message_id: %Binary.MessageIdData{ledgerId: 1, entryId: 2}}
    state = %{reporting_state() | flow_outstanding_permits: 1}

    assert {:noreply, %{flow_outstanding_permits: 50}} =
             Worker.handle_info({:broker_message, Delivery.corrupt(command, "invalid")}, state)

    assert %Binary.CommandAck{validation_error: :ChecksumMismatch} = sent_ack()
    assert %Binary.CommandFlow{messagePermits: 50} = sent_flow()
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

      ack = sent_ack()
      assert ack.validation_error == :BatchDeSerializeError
    end

    test "rejects a batch that ends before its advertised message count" do
      payload = batch_payload(["only one"])
      delivery = delivery(:NONE, payload, num_messages_in_batch: 2)

      assert {:noreply, _state} = Worker.handle_info(delivery, reporting_state())
      assert_received {:invalid, %{validation_error: :batch_deserialization_failed}}
      refute_received {:handled, _message}
    end

    test "rejects the whole entry when the last message has malformed metadata or a truncated payload" do
      malformed_metadata = <<1::32, 0xFF>>
      second = batch_payload(["second"])
      truncated_payload = binary_part(second, 0, byte_size(second) - 1)

      for last <- [malformed_metadata, truncated_payload] do
        payload = batch_payload(["first"]) <> last
        delivery = delivery(:NONE, payload, num_messages_in_batch: 2)

        assert {:noreply, _state} = Worker.handle_info(delivery, reporting_state())
        assert_received {:invalid, %{validation_error: :batch_deserialization_failed, payload: ^payload}}
        refute_received {:invalid, _message}
        refute_received {:handled, _message}
      end
    end

    test "rejects the whole entry when a message lacks its size or a property lacks its value" do
      for metadata <- [<<>>, <<10, 3, 10, 1, "k", 24, 1>>] do
        payload = <<byte_size(metadata)::32, metadata::binary, "x">>
        delivery = delivery(:NONE, payload, num_messages_in_batch: 1)

        assert {:noreply, _state} = Worker.handle_info(delivery, reporting_state())
        assert_received {:invalid, %{validation_error: :batch_deserialization_failed}}
        refute_received {:handled, _message}
      end
    end

    test "rejects a corrupt redelivery without acknowledging the skipped index separately" do
      batch = batch_payload(["first", "second"])
      payload = binary_part(batch, 0, byte_size(batch) - 1)
      {:broker_message, {command, rest}} = delivery(:NONE, payload, num_messages_in_batch: 2)
      redelivery = {:broker_message, {%{command | ack_set: [0b10]}, rest}}
      state = %{reporting_state() | acks: Ack.new(batch_index_ack_enabled: true)}

      assert {:noreply, state} = Worker.handle_info(redelivery, state)
      assert state.flow_outstanding_permits == 99
      assert_received {:invalid, %{validation_error: :batch_deserialization_failed}}
      refute_received {:invalid, _}
      refute_received {:handled, _}
      assert sent_ack().validation_error == :BatchDeSerializeError
      refute_received {:"$gen_cast", {:send_frame, _}}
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
      assert sent_ack().validation_error == :UncompressedSizeCorruption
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

      ack = sent_ack()
      assert ack.validation_error == :DecompressionError
    end

    test "acknowledges an output-size mismatch as UncompressedSizeCorruption" do
      delivery = delivery(:ZLIB, :zlib.compress(<<"first ">>) <> :zlib.compress(<<"second">>), uncompressed_size: 12)

      Worker.handle_info(delivery, reporting_state())

      ack = sent_ack()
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

    test "deliver a message compressed as a whole and buffer its chunk ACKs like other entries" do
      compressed = :zlib.compress(@chunked)
      half = div(byte_size(compressed), 2)
      <<first::binary-size(^half), second::binary>> = compressed

      # 3.0 compresses before splitting, so every chunk repeats the whole message's
      # uncompressed size and the compressed total.
      opts = [uncompressed_size: byte_size(@chunked), total_chunk_msg_size: byte_size(compressed)]

      buffer = AckBuffer.new(ack_buffer_size: 3, ack_flush_interval_ms: 60_000)
      state = %{reporting_state() | ack_buffer: buffer, max_pending_chunked_messages: 10}
      pending = %Binary.MessageIdData{ledgerId: 1, entryId: 10}
      {:reply, :ok, state} = Worker.handle_call({:ack, [pending]}, :from, state)
      refute_received {:"$gen_cast", {:send_frame, _}}
      {:noreply, _state} = deliver_chunks([{first, opts}, {second, opts}], state)

      assert_received {:handled, message}
      refute_received {:invalid, _message}

      assert message.payload == @chunked
      assert Enum.sort(Enum.map(sent_ack().message_id, & &1.entryId)) == [1, 2, 10]
      refute_received {:"$gen_cast", {:send_frame, _}}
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

      assert sent_ack().ack_type == :Cumulative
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

    test "a repeated chunk replaces the payload and ACK id but keeps both deliveries in arrival order" do
      state = struct(reporting_state(), max_pending_chunked_messages: 1)
      compressed = :zlib.compress(@chunked)
      <<first, rest::binary>> = compressed
      original = chunk_delivery(0, "bad", uncompressed_size: byte_size(@chunked), total_chunk_msg_size: 1)

      {:broker_message, {command, bytes}} =
        chunk_delivery(0, <<first>>, uncompressed_size: 1, total_chunk_msg_size: byte_size(compressed))

      replacement = put_in(command.message_id.entryId, 3)

      {:noreply, state} = Worker.handle_info(original, state)
      {:noreply, state} = Worker.handle_info({:broker_message, {replacement, bytes}}, state)
      refute_received {:handled, _}
      refute_received {:invalid, _}

      {:noreply, state} = Worker.handle_info(chunk_delivery(1, rest, []), state)
      assert_received {:handled, message}
      assert message.payload == @chunked
      assert Enum.sort(Enum.map(message.message_id, & &1.entryId)) == [2, 3]
      assert Enum.map(message.raw.command, & &1.message_id.entryId) == [1, 3, 2]
      assert Enum.map(message.raw.metadata, & &1.chunk_id) == [0, 0, 1]
      assert state.flow_outstanding_permits == 97
    end

    test "uses chunk zero metadata when chunks arrive out of order" do
      compressed = :zlib.compress(@chunked)
      half = div(byte_size(compressed), 2)
      <<first::binary-size(^half), second::binary>> = compressed
      canonical = [uncompressed_size: byte_size(@chunked), total_chunk_msg_size: byte_size(compressed)]
      inconsistent = [uncompressed_size: 1, total_chunk_msg_size: byte_size(compressed)]
      state = struct(reporting_state(), max_pending_chunked_messages: 10)

      {:broker_message, {command, bytes}} = chunk_delivery(1, second, inconsistent)
      broker = Binary.BrokerEntryMetadata.encode(%Binary.BrokerEntryMetadata{index: 42})
      entry = <<0x0E02::16, byte_size(broker)::32, broker::binary, bytes::binary>>

      {:noreply, state} = Worker.handle_info({:broker_message, {command, entry}}, state)
      {:noreply, _state} = Worker.handle_info(chunk_delivery(0, first, canonical), state)

      assert_received {:handled, message}
      assert message.payload == @chunked
      assert Enum.map(message.raw.metadata, & &1.chunk_id) == [1, 0]
      assert [%{index: 42}, nil] = message.raw.broker_metadata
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
      assert invalid.chunk_metadata.received_chunks == 2
      assert invalid.payload == "first second"
      assert Enum.map(invalid.raw.metadata, & &1.chunk_id) == [0, 1]

      ack = sent_ack()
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
      assert %Binary.CommandAck{} = sent_ack()
      refute_received {:"$gen_cast", {:send_frame, _flow}}
    end

    test "is left alone while it still has time", ctx do
      {:noreply, state} = Worker.handle_info(:cleanup_expired_chunks, age(ctx.state, 10))

      assert map_size(state.chunked_message_contexts) == 1
      refute_received {:telemetry, _measurements, _metadata}
    end
  end

  test "logs an acknowledgement it cannot encode and keeps running" do
    unencodable = %Binary.MessageIdData{ledgerId: -1, entryId: 0}

    log =
      capture_log(fn ->
        assert {:reply, :ok, _state} = Worker.handle_call({:ack, [unencodable]}, :from, reporting_state())
      end)

    assert log =~ "Failed to send command"
    refute_received {:"$gen_cast", {:send_frame, _frame}}
  end

  test "logs a redelivery request it cannot encode and keeps running" do
    state = %{reporting_state() | redelivery_interval: 60_000}
    unencodable = %Binary.MessageIdData{ledgerId: -1, entryId: 0}
    assert {:reply, :ok, state} = Worker.handle_call({:nack, [unencodable]}, :from, state)

    log = capture_log(fn -> assert {:noreply, _state} = Worker.handle_info(:trigger_redelivery, state) end)

    assert log =~ "Failed to send command"
    refute_received {:"$gen_cast", {:send_frame, _redelivery}}
  end

  test "grants nothing when its flow policy asks for more permits than the broker accepts in one grant" do
    state = %{reporting_state() | flow_policy: {Flow, :grant_fixed, [self(), 2_147_483_648]}}

    log = capture_log(fn -> assert Pulsar.Consumer.Flow.refill(state, 1) == state end)

    assert log =~ "Unexpected flow policy result"
    refute_received {:"$gen_cast", {:send_frame, _flow}}
  end

  describe "reaching the end of a terminated topic" do
    test "keeps consuming by default" do
      state = %{worker_state() | callback_state: :unchanged, ready: true}

      assert {:noreply, ^state} = Worker.handle_info({:broker_message, %Binary.CommandReachedEndOfTopic{}}, state)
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
