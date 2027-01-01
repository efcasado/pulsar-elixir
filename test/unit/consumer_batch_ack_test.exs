defmodule Pulsar.Consumer.BatchAckTest do
  @moduledoc false
  use ExUnit.Case, async: true

  alias Pulsar.Consumer.Ack
  alias Pulsar.Consumer.AckBuffer
  alias Pulsar.Consumer.DeadLetter
  alias Pulsar.Consumer.Decoder
  alias Pulsar.Consumer.Options
  alias Pulsar.Consumer.Worker
  alias Pulsar.Protocol.Binary.Pulsar.Proto, as: Binary
  alias Pulsar.Test.Support.BrokerStub
  alias Pulsar.Test.Support.Delivery
  alias Pulsar.Test.Support.Flow
  alias Pulsar.Test.Support.ProducerRoot

  defmodule Callback do
    @moduledoc false
    use Pulsar.Consumer.Callback

    def init(answers, _context), do: {:ok, answers}

    def handle_message(message, answers) do
      # The worker is driven inline, so this lands in the test process.
      send(self(), {:delivered, message.payload})

      case Map.get(answers, message.payload, :ack) do
        :ack -> {:ok, answers}
        {:ack, next} -> {:ok, next}
        {:defer, next} -> {:noreply, next}
        :defer -> {:noreply, answers}
        :nack -> {:error, :rejected, answers}
        :raise -> raise "boom"
        {:stop, reason} -> {:stop, reason, answers}
      end
    end

    def handle_call(:arm_timeout, _from, answers), do: {:reply, :armed, answers, 500}
    def handle_call(:rotate, _from, answers), do: {:stop, :rotate, :ok, answers}

    def handle_cast(:rotate, answers), do: {:stop, :rotate, answers}
    def handle_cast(:arm_timeout, answers), do: {:noreply, answers, 500}
    def handle_cast(:ignore, answers), do: {:noreply, answers}
    def handle_continue(:rotate, answers), do: {:stop, :rotate, answers}
    def handle_continue(:arm_timeout, answers), do: {:noreply, answers, 500}

    def became_active(answers), do: {:noreply, answers, 500}
    def became_passive(answers), do: {:noreply, answers, :hibernate}
    def reached_end_of_topic(answers), do: {:noreply, answers, 500}

    def handle_info(:arm_timeout, answers), do: {:noreply, answers, 0}
    def handle_info(:hibernate, answers), do: {:noreply, answers, :hibernate}
    def handle_info({:stop, reason}, answers), do: {:stop, reason, answers}

    def handle_info(message, answers) do
      send(self(), {:callback_info, message})
      {:noreply, answers}
    end

    def terminate(reason, _answers) do
      send(self(), {:terminated, reason})
      :ok
    end

    def handle_invalid_message(message, answers) do
      send(self(), {:delivered, message.payload})

      case Map.get(answers, message.payload, :ack) do
        :ack -> {:ok, answers}
        :defer -> {:noreply, answers}
        :nack -> {:error, :rejected_invalid_message, answers}
        {:stop, reason} -> {:stop, reason, answers}
      end
    end
  end

  # Stands in for the dead letter producer's worker.
  defmodule DeadLetterProducer do
    @moduledoc false
    use GenServer

    def start_link({refuse, notify_pid}), do: GenServer.start_link(__MODULE__, {refuse, notify_pid})

    @impl true
    def init(state), do: {:ok, state}

    @impl true
    def handle_cast({:send_message, payload, _metadata, from}, {refuse, notify_pid} = state) do
      if payload in refuse do
        GenServer.reply(from, {:error, :message_too_large})
      else
        send(notify_pid, {:diverted, payload})
        GenServer.reply(from, {:ok, %Binary.MessageIdData{ledgerId: 9, entryId: 1, partition: -1}})
      end

      {:noreply, state}
    end
  end

  @topic "persistent://public/default/orders"
  @ledger 7
  @entry 42

  describe "buffering acknowledgements" do
    test "a flush preserves the remaining idle timeout returned by a callback" do
      state = %{buffered_worker(ack_flush_interval_ms: 20) | ready: true}
      state = deliver_unbatched(state, "one")
      before_arm = System.monotonic_time(:millisecond)
      assert {:reply, :armed, state, 500} = Worker.handle_call(:arm_timeout, :from, state)
      after_arm = System.monotonic_time(:millisecond)

      assert_receive {:timeout, _, {:flush_acks, _}} = flush
      before_flush = System.monotonic_time(:millisecond)
      assert {:noreply, _, remaining} = Worker.handle_info(flush, state)
      after_flush = System.monotonic_time(:millisecond)
      assert remaining >= max(0, 500 - (after_flush - before_arm))
      assert remaining <= max(0, 500 - (before_flush - after_arm))
      assert [_] = acks()
    end

    test "a flush keeps a timeout armed by a cast or a continuation" do
      for arm <- [&Worker.handle_cast(:arm_timeout, &1), &Worker.handle_continue({:callback, :arm_timeout}, &1)] do
        state = %{buffered_worker(ack_flush_interval_ms: 1) | ready: true}
        state = deliver_unbatched(state, "one")
        assert {:noreply, state, 500} = arm.(state)
        assert_receive {:timeout, _, {:flush_acks, _}} = flush
        assert {:noreply, _, remaining} = Worker.handle_info(flush, state)
        assert remaining in 0..500
        assert [_] = acks()
      end
    end

    test "a flush keeps a timeout or hibernation returned from a notification" do
      notifications = [
        {&Worker.handle_info({:broker_message, %Binary.CommandActiveConsumerChange{is_active: true}}, &1), 500},
        {&Worker.handle_info({:broker_message, %Binary.CommandActiveConsumerChange{is_active: false}}, &1), :hibernate},
        {&Worker.handle_info({:broker_message, %Binary.CommandReachedEndOfTopic{}}, &1), 500},
        {&Worker.handle_continue(:init_callback, %{&1 | init_args: %{}, withheld_activity: :became_active}), 500}
      ]

      for {notify, timeout} <- notifications do
        state = %{buffered_worker(ack_flush_interval_ms: 1) | ready: true}
        state = deliver_unbatched(state, "one")
        assert {:noreply, state, ^timeout} = notify.(state)
        assert_receive {:timeout, _, {:flush_acks, _}} = flush
        assert {:noreply, _, kept} = Worker.handle_info(flush, state)
        assert if(timeout == :hibernate, do: kept == :hibernate, else: kept in 0..500)
        assert [_] = acks()
      end
    end

    test "a flush keeps a callback's hibernation" do
      state = %{buffered_worker(ack_flush_interval_ms: 1) | ready: true}
      state = deliver_unbatched(state, "one")
      assert {:noreply, state, :hibernate} = Worker.handle_info(:hibernate, state)
      assert_receive {:timeout, _, {:flush_acks, _}} = flush
      assert {:noreply, _, :hibernate} = Worker.handle_info(flush, state)
      assert [_] = acks()
    end

    test "a delivery or a cast ends a callback's timeout before the next flush" do
      for clear <- [&deliver_unbatched(&1, "two", entry: 2), &elem(Worker.handle_cast(:ignore, &1), 1)] do
        state = %{buffered_worker(ack_flush_interval_ms: 1, ack_buffer_size: 3) | ready: true}
        state = deliver_unbatched(state, "one", entry: 1)
        assert {:noreply, state, 0} = Worker.handle_info(:arm_timeout, state)
        state = clear.(state)
        assert_receive {:timeout, _, {:flush_acks, _}} = flush
        assert {:noreply, _} = Worker.handle_info(flush, state)
      end
    end

    test "a late timeout keeps an idle timeout and reaches neither the callback nor the next buffer" do
      state = %{buffered_worker(ack_flush_interval_ms: 1, ack_buffer_size: 2) | ready: true}
      state = deliver_unbatched(state, "one", entry: 1)
      assert_receive {:timeout, _, {:flush_acks, _}} = late
      state = deliver_unbatched(state, "two", entry: 2)
      assert [_] = acks()

      assert {:noreply, state, 0} = Worker.handle_info(:arm_timeout, state)
      assert {:noreply, state, 0} = Worker.handle_info(late, state)
      assert {:reply, true, state} = Worker.handle_call(:ready?, :from, state)
      assert {:noreply, ^state} = Worker.handle_info(late, state)
      state = deliver_unbatched(state, "three", entry: 3)
      assert {:noreply, ^state} = Worker.handle_info(late, state)
      refute_received {:callback_info, _}
      assert [] == acks()

      assert_receive {:timeout, _, _} = current
      assert {:noreply, _} = Worker.handle_info(current, state)
      assert [tail] = acks()
      assert tail.message_id == [message_id(3)]
    end

    @tag :capture_log
    test "an incomplete chunk id from the broker cannot discard a pending ACK" do
      state = buffered_worker(ack_buffer_size: 2, ack_flush_interval_ms: 60_000)
      state = deliver_unbatched(state, "one", entry: 1)
      command = %Binary.CommandMessage{consumer_id: 1, message_id: message_id(2)}
      {_, rest} = Delivery.message(command, %Binary.MessageMetadata{num_messages_in_batch: 0}, "two")
      id = %{message_id(2) | first_chunk_message_id: %Binary.MessageIdData{}}

      assert {:noreply, _} = Worker.handle_info({:broker_message, {%{command | message_id: id}, rest}}, state)
      assert [ack] = acks()
      assert ack.message_id == [message_id(1)]
    end

    test "flushes 100 entries by default and the tail on its own timer" do
      state = Enum.reduce(1..99, buffered_worker([]), fn n, state -> deliver_unbatched(state, "ok", entry: n) end)
      assert [] == acks()
      state = deliver_unbatched(state, "ok", entry: 100)
      assert [ack] = acks()
      assert Enum.sort(Enum.map(ack.message_id, & &1.entryId)) == Enum.to_list(1..100)

      state = deliver_unbatched(state, "tail", entry: 101)
      assert [] == acks()
      timer = state.ack_buffer.timer
      assert_receive {:timeout, ^timer, _} = timeout
      assert {:noreply, state} = Worker.handle_info(timeout, state)
      assert [tail] = acks()
      assert tail.message_id == [message_id(101)]
      :ok = Worker.terminate(:normal, state)
      assert [] == acks()
    end

    test "a new delivery keeps the original timer and a foreign timeout goes to the callback" do
      state = deliver_unbatched(buffered_worker(ack_flush_interval_ms: 60_000), "one", entry: 1)
      timer = state.ack_buffer.timer
      state = deliver_unbatched(state, "two", entry: 2)
      assert timer == state.ack_buffer.timer
      assert Process.read_timer(timer) in 30_001..60_000

      foreign = {:timeout, make_ref(), {:flush_acks, make_ref()}}
      state = %{state | ready: true}
      assert {:noreply, ^state} = Worker.handle_info(foreign, state)
      assert_received {:callback_info, ^foreign}
      assert [] == acks()
    end

    test "a manual list flushes as one frame even at a threshold of one" do
      ids = Enum.map(1..200, &message_id/1)

      for size <- [1, 100, 200] do
        state = buffered_worker(ack_buffer_size: size)
        {:reply, :ok, _} = Worker.handle_call({:ack, ids}, :from, state)
        assert [ack] = acks()
        assert Enum.sort(ack.message_id) == ids
      end
    end

    test "a flush splits at 10,000 entries and sends the tail immediately" do
      state = buffered_worker(ack_buffer_size: 100)
      ids = Enum.map(1..10_001, &message_id/1)
      {:reply, :ok, _} = Worker.handle_call({:ack, ids}, :from, state)
      assert [first, last] = acks()
      assert length(first.message_id) == 10_000
      assert length(last.message_id) == 1
      assert Enum.sort(first.message_id ++ last.message_id) == ids
    end

    test "two manual calls crossing the threshold flush together" do
      state = buffered_worker(ack_buffer_size: 3, ack_flush_interval_ms: 60_000)
      {:reply, :ok, state} = Worker.handle_call({:ack, Enum.map(1..2, &message_id/1)}, :from, state)
      assert [] == acks()
      {:reply, :ok, _} = Worker.handle_call({:ack, Enum.map(3..4, &message_id/1)}, :from, state)
      assert [ack] = acks()
      assert Enum.sort(ack.message_id) == Enum.map(1..4, &message_id/1)
    end

    test "a manual ACK crossing the limit includes pending entries only once" do
      for entries <- [1..3, 2..3] do
        state = deliver_unbatched(buffered_worker(ack_buffer_size: 2), "one", entry: 1)
        {:reply, :ok, _} = Worker.handle_call({:ack, Enum.map(entries, &message_id/1)}, :from, state)
        assert [ack] = acks()
        assert Enum.sort(ack.message_id) == Enum.map(1..3, &message_id/1)
      end
    end

    test "a threshold of one sends immediately for either acknowledgement type" do
      for type <- [:individual, :cumulative] do
        state = buffered_worker(ack_buffer_size: 1, subscription_type: :exclusive, ack_type: type)
        deliver_unbatched(state, "one")
        assert [ack] = acks()
        assert ack.message_id == [message_id()]
      end
    end

    test "an unbatched cumulative list contributes only its furthest entry toward the threshold" do
      state = buffered_worker(subscription_type: :exclusive, ack_type: :cumulative, ack_buffer_size: 2)
      {:reply, :ok, state} = Worker.handle_call({:ack, Enum.map([1, 3, 2], &message_id/1)}, :from, state)
      assert [] == acks()
      deliver_unbatched(state, "next", entry: 4)
      assert [%{ack_type: :Cumulative, message_id: [cursor]}] = acks()
      assert cursor == message_id(4)
    end

    test "the cumulative buffer sends only the furthest cursor, counting each target entry once" do
      state =
        buffered_worker(
          subscription_type: :exclusive,
          ack_type: :cumulative,
          ack_buffer_size: 2,
          batch_index_ack_enabled: true
        )

      {:reply, :ok, state} = Worker.handle_call({:ack, [message_id(1), batch_id(0), message_id(2)]}, :from, state)
      {:reply, :ok, state} = Worker.handle_call({:ack, [batch_id(1)]}, :from, state)
      state = deliver_unbatched(state, "older", entry: 3)
      assert [] == acks()
      deliver_unbatched(state, "next", entry: @entry + 1)
      assert [%{ack_type: :Cumulative, message_id: [id]}] = acks()
      assert id == message_id(@entry + 1)
    end

    test "the last cumulative mask replaces earlier prefixes on the original timer" do
      state =
        buffered_worker(
          subscription_type: :exclusive,
          ack_type: :cumulative,
          ack_flush_interval_ms: 10,
          batch_index_ack_enabled: true
        )

      state = deliver_unbatched(state, "first", entry: 1)
      timer = state.ack_buffer.timer
      state = deliver(%{state | callback_state: %{"c" => :defer}}, ["a", "b", "c"])
      assert [] == acks()
      assert_receive {:timeout, ^timer, {:flush_acks, _}} = timeout
      assert {:noreply, _} = Worker.handle_info(timeout, state)
      assert [%{ack_type: :Cumulative, message_id: [%{entryId: @entry, ack_set: [0b100]}]}] = acks()
    end

    test "an invalid delivery never puts a validation error on earlier acknowledgements" do
      state = deliver_unbatched(buffered_worker([]), "one", entry: 1)
      command = %Binary.CommandMessage{consumer_id: state.consumer_id, message_id: message_id(2)}
      assert {:noreply, _} = Worker.handle_info({:broker_message, Delivery.corrupt(command, "invalid")}, state)
      assert [first, invalid] = acks()
      assert first.message_id == [message_id(1)]
      assert first.validation_error == nil
      assert invalid.message_id == [message_id(2)]
      assert invalid.validation_error == :ChecksumMismatch
    end

    test "a NACK without a redelivery interval leaves the buffer and its timer pending" do
      state = deliver_unbatched(buffered_worker(ack_flush_interval_ms: 10), "one", entry: 1)
      timer = state.ack_buffer.timer
      {:reply, :ok, state} = Worker.handle_call({:nack, [message_id(2)]}, :from, state)
      assert [] == acks()
      assert_receive {:timeout, ^timer, {:flush_acks, _}} = timeout
      assert {:noreply, _} = Worker.handle_info(timeout, state)
      assert [%{message_id: [id]}] = acks()
      assert id == message_id(1)
    end

    test "flushes before a NACK and before requesting its redelivery" do
      state = deliver_unbatched(buffered_worker(redelivery_interval: 60_000), "one", entry: 1)
      {:reply, :ok, state} = Worker.handle_call({:nack, [message_id(2)]}, :from, state)
      assert [first] = acks()
      assert first.message_id == [message_id(1)]
      state = deliver_unbatched(state, "three", entry: 3)
      {:noreply, _} = Worker.handle_info(:trigger_redelivery, state)
      commands = receive_commands()
      assert [%Binary.CommandAck{} = last, %Binary.CommandRedeliverUnacknowledgedMessages{} = retry] = commands
      assert last.message_id == [message_id(3)]
      assert retry.message_ids == [message_id(2)]
    end

    test "shutdown and crashes flush earlier successes" do
      for reason <- [:normal, :shutdown, {:shutdown, :finished}, :boom] do
        state = deliver_unbatched(buffered_worker([]), "one")
        :ok = Worker.terminate(reason, state)
        assert [ack] = acks()
        assert ack.message_id == [message_id()]
      end
    end

    test "a callback stop flushes pending entries before callback termination, even as a broker reason" do
      for callback <- [:call, :cast, :info, :continue] do
        state = %{buffered_worker([]) | ready: true}
        state = deliver_unbatched(state, "one")

        {result, reason} =
          case callback do
            :call -> {Worker.handle_call(:rotate, :from, state), :rotate}
            :cast -> {Worker.handle_cast(:rotate, state), :rotate}
            :info -> {Worker.handle_info({:stop, :broker_crashed}, state), :broker_crashed}
            :continue -> {Worker.handle_continue({:callback, :rotate}, state), :rotate}
          end

        assert result in [{:stop, reason, state}, {:stop, reason, :ok, state}]
        :ok = Worker.terminate(reason, state)
        assert_received event when elem(event, 0) in [:"$gen_cast", :terminated]
        assert {:"$gen_cast", {:send_frame, frame}} = event
        assert {:ok, %Binary.CommandAck{message_id: [id]}} = Pulsar.Protocol.decode(frame)
        assert id == message_id()
        assert_received {:terminated, ^reason}
      end
    end

    test "a broker close, crash or disconnect discards pending acknowledgements" do
      monitor = make_ref()

      events = [
        {{:broker_message, %Binary.CommandCloseConsumer{}}, :broker_close_requested},
        {{:DOWN, monitor, :process, self(), :boom}, :broker_crashed},
        {{:EXIT, self(), :broker_disconnected}, :broker_disconnected}
      ]

      for {event, reason} <- events do
        state = %{buffered_worker([]) | broker_monitor: monitor}
        state = deliver_unbatched(state, "one")
        assert {:stop, ^reason, stopped} = Worker.handle_info(event, state)
        :ok = Worker.terminate(reason, stopped)
        assert [] == acks()
      end
    end

    test "a delivery stop sends pending entries before its own ACK" do
      state = %{buffered_worker([]) | callback_state: %{"last" => {:stop, :rotate}}}
      state = deliver_unbatched(state, "one", entry: 1)
      assert {:stop, :rotate, stopped} = Worker.handle_info(unbatched_delivery("last", []), state)
      assert [first, last] = acks()
      :ok = Worker.terminate(:rotate, stopped)
      assert [] == acks()
      assert first.message_id == [message_id(1)]
      assert last.message_id == [message_id()]
    end

    test "a successful dead letter publish flushes pending entries before its own ACK" do
      state = %{buffered_worker([]) | dead_letter: diverting_state().dead_letter}
      state = deliver_unbatched(state, "one", entry: 1)
      deliver_unbatched(state, "rejected", redelivery_count: 1)
      assert diverted_payloads() == ["rejected"]
      assert [first, diverted] = acks()
      assert first.message_id == [message_id(1)]
      assert diverted.message_id == [message_id()]
    end

    test "immediate ACKs combine batch indexes and other entries in one call" do
      state = buffered_worker(batch_index_ack_enabled: true, ack_buffer_size: 1)
      ids = [batch_id(0), message_id(1), batch_id(2)]
      {:reply, :ok, _} = Worker.handle_call({:ack, ids}, :from, state)
      assert [ack] = acks()

      assert Enum.sort(for id <- ack.message_id, do: {id.entryId, id.ack_set}) ==
               [{1, []}, {@entry, [0b010]}]
    end

    test "a manual ACK updates the buffered mask for the same entry" do
      state = buffered_worker(batch_index_ack_enabled: true, ack_buffer_size: 2)
      {:reply, :ok, state} = Worker.handle_call({:ack, [batch_id(0)]}, :from, state)
      {:reply, :ok, state} = Worker.handle_call({:ack, [batch_id(2)]}, :from, state)
      assert [] == acks()
      deliver_unbatched(state, "another", entry: 1)
      assert [ack] = acks()

      assert Enum.sort_by(ack.message_id, & &1.entryId) ==
               [message_id(1), %{message_id() | batch_size: 3, ack_set: [0b010]}]
    end

    test "an id with the -1 that brokers set for no batch index is that of a whole entry" do
      state = buffered_worker(ack_buffer_size: 1)
      id = %{message_id() | partition: -1, batch_index: -1}

      assert {:reply, :ok, _state} = Worker.handle_call({:ack, [id]}, :from, state)
      assert [%{message_id: [^id]}] = acks()
    end

    test "a completed producer batch counts as one entry alongside an unbatched message" do
      for payloads <- [["a"], ["a", "b", "c"]], indexed <- [false, true] do
        state = buffered_worker(ack_buffer_size: 2, batch_index_ack_enabled: indexed)
        state = deliver(state, payloads)
        assert [] == acks()
        deliver_unbatched(state, "another", entry: 1)
        assert [ack] = acks()
        assert Enum.sort(ack.message_id) == [message_id(1), message_id()]
      end
    end

    test "a duplicate index in a large call cannot reopen a buffered whole entry" do
      state = buffered_worker(batch_index_ack_enabled: true, ack_buffer_size: 2)
      state = deliver(state, ["a", "b", "c"])
      assert [] == acks()
      ids = [batch_id(1), message_id(1), message_id(2)]
      {:reply, :ok, state} = Worker.handle_call({:ack, ids}, :from, state)
      assert [ack] = acks()
      assert Enum.sort(ack.message_id) == [message_id(1), message_id(2), message_id()]
      assert state.acks.acked == %{}
    end

    test "a manual list splits at the broker byte limit even with immediate flushing" do
      ids = Enum.map(1..200, &message_id/1)
      frames = send_with_limit(ids, 320, ack_buffer_size: 1)
      assert length(frames) > 1
      assert Enum.sort(List.flatten(frames)) == ids
    end

    test "splits partial masks that would exceed the broker limit together" do
      ids = for entry <- [1, 2], do: %{batch_id(0) | entryId: entry, batch_size: 1024}
      assert [[first], [last]] = send_with_limit(ids, 320, ack_buffer_size: 2, batch_index_ack_enabled: true)
      assert [-2 | _] = first.ack_set
      assert [-2 | _] = last.ack_set
      assert Enum.sort([first.entryId, last.entryId]) == [1, 2]
    end

    test "a cumulative mask too large for the broker moves the cursor only to the previous entry" do
      for {pending, on_ack, on_terminate} <- [{@entry - 1, [], [@entry - 1]}, {@entry - 2, [@entry - 1], []}] do
        state =
          buffered_worker(
            ack_type: :cumulative,
            subscription_type: :exclusive,
            ack_buffer_size: 2,
            batch_index_ack_enabled: true
          )

        state = %{state | acks: %{state.acks | max_ack_size: 1024}}
        state = deliver_unbatched(state, "one", entry: pending)
        {:reply, :ok, state} = Worker.handle_call({:ack, [%{batch_id(0) | batch_size: 8192}]}, :from, state)
        assert Enum.map(acks(), &{&1.ack_type, &1.message_id}) == Enum.map(on_ack, &{:Cumulative, [message_id(&1)]})
        :ok = Worker.terminate(:normal, state)
        assert Enum.map(acks(), &{&1.ack_type, &1.message_id}) == Enum.map(on_terminate, &{:Cumulative, [message_id(&1)]})
      end
    end

    test "falls back to the default frame limit when the broker does not answer with one" do
      for answer <- [nil, {:error, :disconnected}, 0, -1] do
        broker = start_supervised!({BrokerStub, {self(), max_message_size: answer}}, id: make_ref())
        assert Pulsar.Broker.get_max_message_size(broker) == nil
        state = %{buffered_worker([]) | broker_pid: broker}
        {:noreply, state, _} = Worker.handle_continue(:send_initial_flow, state)
        assert state.acks.max_ack_size == Pulsar.Protocol.default_max_frame_size()
      end
    end

    test "an oversized individual mask waits for the whole entry" do
      state = buffered_worker(ack_buffer_size: 1, batch_index_ack_enabled: true)
      state = %{state | acks: %{state.acks | max_ack_size: 256}}
      ids = for index <- 0..2047, do: %{batch_id(index) | batch_size: 2048}
      [first | rest] = ids
      {:reply, :ok, state} = Worker.handle_call({:ack, [first]}, :from, state)
      assert [] == acks()
      {:reply, :ok, _} = Worker.handle_call({:ack, rest}, :from, state)
      assert [%{message_id: [entry]}] = acks()
      assert entry == message_id()
    end

    test "a NACK flushes the mask without clearing the failed index" do
      state = buffered_worker(batch_index_ack_enabled: true, redelivery_interval: 60_000)
      state = deliver(%{state | callback_state: %{"b" => :nack}}, ["a", "b", "c"])
      assert [%{message_id: [%{ack_set: [0b010]}]}] = acks()
      {:noreply, _} = Worker.handle_info(:trigger_redelivery, state)
      assert [%Binary.CommandRedeliverUnacknowledgedMessages{message_ids: [id]}] = receive_commands()
      assert id == message_id()
    end

    test "combines automatic and manual acknowledgements once per distinct entry" do
      state = buffered_worker(ack_buffer_size: 3)
      state = deliver_unbatched(state, "one", entry: 1)
      {:reply, :ok, state} = Worker.handle_call({:ack, [message_id(1), message_id(2)]}, :from, state)
      assert [] == acks()

      deliver_unbatched(state, "three", entry: 3)
      assert [ack] = acks()
      assert Enum.sort(ack.message_id) == Enum.map(1..3, &message_id/1)
    end
  end

  describe "acking a batched message" do
    test "passes the last successful callback's state to the next delivery" do
      after_b = %{"c" => {:stop, :normal}}
      after_a = %{"b" => {:ack, after_b}}
      state = deliver(worker_state(%{"a" => {:ack, after_a}}), ["a", "b"])
      assert [%{message_id: [%{batch_index: nil}]}] = acks()

      assert {:stop, :normal, _state} = deliver_result(state, ["c", "d"])
      assert delivered_payloads() == ["a", "b", "c"]
    end

    test "passes callback state through a deferred message and on to the next delivery" do
      after_c = %{"d" => {:stop, :normal}}
      after_b = %{"c" => {:ack, after_c}}
      after_a = %{"b" => {:defer, after_b}}
      answers = %{"a" => {:ack, after_a}}
      state = deliver(worker_state(answers), ["a", "b", "c"])
      assert [] == acks()

      {:reply, :ok, state} = Worker.handle_call({:ack, [batch_id(1)]}, self(), state)
      assert [%{message_id: [%{batch_index: nil}]}] = acks()
      assert {:stop, :normal, _state} = deliver_result(state, ["d", "e"])
      assert delivered_payloads() == ["a", "b", "c", "d"]
    end

    test "a normal callback stop records its message and halts the rest of the batch" do
      answers = %{"b" => {:stop, :normal}}
      assert {:stop, :normal, state} = deliver_result(worker_state(answers), ["a", "b", "c"])

      assert_received {:delivered, "a"}
      assert_received {:delivered, "b"}
      refute_received {:delivered, "c"}
      assert state.callback_state == answers
      assert [] == acks()
      assert map_size(state.acks.acked) == 1
    end

    test "a reasoned callback stop carries its reason" do
      assert {:stop, {:shutdown, :complete}, _state} =
               deliver_result(worker_state(%{"a" => {:stop, {:shutdown, :complete}}}), ["a"])

      assert [_ack] = acks()
    end

    test "an invalid-message callback can acknowledge and stop" do
      state = worker_state(%{"invalid" => {:stop, :normal}})
      command = %Binary.CommandMessage{consumer_id: 1, message_id: message_id()}
      delivery = {:broker_message, Delivery.corrupt(command, "invalid")}

      assert {:stop, :normal, _state} = Worker.handle_info(delivery, state)
      assert_received {:delivered, "invalid"}
      assert [ack] = acks()
      assert ack.validation_error == :ChecksumMismatch
    end

    test "an invalid-message callback can opt into redelivery" do
      state = worker_state(%{"invalid" => :nack}, redelivery_interval: 100)
      command = %Binary.CommandMessage{consumer_id: 1, message_id: message_id()}
      delivery = {:broker_message, Delivery.corrupt(command, "invalid")}

      assert {:noreply, state} = Worker.handle_info(delivery, state)
      assert_received {:delivered, "invalid"}
      assert acks() == []
      assert [%{batch_index: nil} = id] = MapSet.to_list(state.acks.nacked)
      assert {id.ledgerId, id.entryId} == {@ledger, @entry}
    end

    test "does not invent a wire validation error for an unknown high-level reason" do
      assert Decoder.wire_validation_error(%Pulsar.Message{validation_error: :future_validation_error}) == nil
    end

    test "acknowledges the entry once, after the last message in it is acked" do
      deliver(worker_state(%{}), ["a", "b", "c"])

      assert [ack] = acks()
      assert [message_id] = ack.message_id
      assert {@ledger, @entry} == {message_id.ledgerId, message_id.entryId}

      assert message_id.batch_index == nil
    end

    test "leaves the entry unacknowledged while any message in it is still outstanding" do
      deliver(worker_state(%{"b" => :defer}), ["a", "b", "c"])

      assert [] == acks()
    end

    test "does not acknowledge the entry when a message in it is nacked" do
      deliver(worker_state(%{"b" => :nack}), ["a", "b", "c"])

      assert [] == acks()
    end

    test "completes the entry when a deferred ack arrives later" do
      state = deliver(worker_state(%{"b" => :defer}), ["a", "b", "c"])
      assert [] == acks()

      {:reply, :ok, _state} = Worker.handle_call({:ack, [batch_id(1)]}, self(), state)

      assert [ack] = acks()
      assert [%{batch_index: nil}] = ack.message_id
    end

    test "counts a redelivered entry from scratch, having dropped what a nack invalidated" do
      state = deliver(worker_state(%{"c" => :nack}), ["a", "b", "c"])
      assert [] == acks()

      state = deliver(%{state | callback_state: %{"c" => :ack}}, ["a", "b", "c"])

      assert [ack] = acks()
      assert [%{batch_index: nil}] = ack.message_id
      assert state.acks.acked == %{}
    end

    test "forgets the entry once it has been acknowledged" do
      state = deliver(worker_state(%{}), ["a", "b", "c"])

      assert state.acks.acked == %{}
    end

    test "starts a tally nothing will finish when a completed entry is acked again" do
      state = deliver(worker_state(%{}), ["a", "b", "c"])
      assert [_ack] = acks()

      {:reply, :ok, state} = Worker.handle_call({:ack, [batch_id(1)]}, self(), state)

      # The entry is gone, so the second ack counts one message of three off an empty tally.
      assert [] == acks()
      assert map_size(state.acks.acked) == 1
    end

    test "acknowledges the entry before a callback crash when the messages already acked complete it" do
      {:reply, :ok, state} = Worker.handle_call({:ack, [batch_id(2)]}, self(), worker_state(%{"c" => :raise}))

      assert_raise RuntimeError, fn -> deliver(state, ["a", "b", "c"]) end

      assert [%{message_id: [%{entryId: @entry, batch_index: nil}]}] = acks()
    end
  end

  describe "nacking a batched message" do
    test "keeps an earlier nack when a callback stops the batch" do
      state = worker_state(%{"a" => :nack, "b" => {:stop, :normal}}, redelivery_interval: 100)

      assert {:stop, :normal, state} = deliver_result(state, ["a", "b", "c"])

      assert delivered_payloads() == ["a", "b"]
      assert acks() == []
      assert {[id], _acks} = Ack.take_nacked(state.acks)
      assert id == message_id()
    end

    test "does not queue a nack for a redelivery that will never be requested" do
      state = deliver(worker_state(%{"b" => :nack}), ["a", "b", "c"])

      # :trigger_redelivery is only scheduled when an interval is configured, so anything
      # recorded here would sit forever with nothing to drain it.
      assert {[], _acks} = Ack.take_nacked(state.acks)
    end

    test "collapses ids to the entry the broker would redeliver" do
      state = deliver(worker_state(%{"a" => :nack, "c" => :nack}, redelivery_interval: 1000), ["a", "b", "c"])

      assert [%{batch_index: nil} = id] = MapSet.to_list(state.acks.nacked)
      assert {@ledger, @entry} == {id.ledgerId, id.entryId}
    end

    test "collapses ids handed to Pulsar.Consumer.nack/2 to their entry" do
      state = worker_state(%{}, redelivery_interval: 1000)

      {:reply, :ok, state} = Worker.handle_call({:nack, [batch_id(0), batch_id(2)]}, self(), state)

      assert [%{batch_index: nil} = id] = MapSet.to_list(state.acks.nacked)
      assert {@ledger, @entry} == {id.ledgerId, id.entryId}
    end

    test "keeps the entry's tally when nothing will ask the nacked message back" do
      state = deliver(worker_state(%{"b" => :nack}), ["a", "b", "c"])

      assert [] == acks()
      assert map_size(state.acks.acked) == 1

      # "a" and "c" were acked before the nack, so acking "b" out of band completes the entry.
      {:reply, :ok, state} = Worker.handle_call({:ack, [batch_id(1)]}, self(), state)

      assert [ack] = acks()
      assert [%{batch_index: nil}] = ack.message_id
      assert state.acks.acked == %{}
    end
  end

  describe "acking a message that was not batched" do
    test "acknowledges it on its own" do
      deliver_unbatched(worker_state(%{}), "solo")

      assert [ack] = acks()
      assert [%{ledgerId: @ledger, entryId: @entry, batch_index: nil}] = ack.message_id
    end

    test "is unaffected by an entry still being counted off" do
      state = deliver(worker_state(%{"b" => :defer}), ["a", "b", "c"])
      assert [] == acks()

      deliver_unbatched(state, "solo", entry: @entry + 1)

      assert [ack] = acks()
      assert [%{entryId: 43}] = ack.message_id
    end
  end

  describe "acking cumulatively" do
    defp cumulative(answers, opts \\ []) do
      worker_state(answers, Keyword.merge([ack_type: :cumulative, subscription_type: :failover], opts))
    end

    test "sends the wire ack type the subscription cursor moves on" do
      deliver_unbatched(cumulative(%{}), "solo")

      assert [%Binary.CommandAck{ack_type: :Cumulative}] = acks()
    end

    test "does not acknowledge the entry while messages batched after the acked one are deferred" do
      deliver(cumulative(%{"b" => :defer, "c" => :defer}), ["a", "b", "c"])

      # Acking the entry would take "b" and "c" with it, which nothing has processed. The entry
      # before is as far as the cursor can go, and it moves the rest of the way once "c" is acked.
      assert [ack] = acks()
      assert [%{ledgerId: @ledger, entryId: 41, batch_index: nil}] = ack.message_id
    end

    test "moves to the entry before a batch until the whole batch is handled" do
      deliver(cumulative(%{}), ["a", "b", "c"])

      assert [%{message_id: [%{entryId: 41}]}, %{message_id: [%{entryId: @entry, batch_index: nil}]}] = acks()
    end

    test "acknowledges the entry once its last message is acked" do
      deliver(cumulative(%{"a" => :defer, "b" => :defer}), ["a", "b", "c"])

      assert [ack] = acks()
      assert [%{ledgerId: @ledger, entryId: @entry, batch_index: nil}] = ack.message_id
    end

    test "moves through a batch with ack sets when batch index acking is on" do
      deliver(cumulative(%{"c" => :defer}, batch_index_ack_enabled: true), ["a", "b", "c"])

      assert [first, second] = acks()
      assert first.ack_type == :Cumulative
      assert second.ack_type == :Cumulative
      assert [%{entryId: @entry, ack_set: [0b110], batch_size: 3}] = first.message_id
      assert [%{entryId: @entry, ack_set: [0b100], batch_size: 3}] = second.message_id
    end

    test "starts from the broker's ack set when a partial entry is redelivered" do
      state = cumulative(%{"d" => :defer}, batch_index_ack_enabled: true)

      # "c" was already acknowledged, while "a", "b", and "d" remain outstanding.
      deliver(state, ["a", "b", "c", "d"], ack_set: [0b1011])

      assert delivered_payloads() == ["a", "b", "d"]
      assert [first, second] = Enum.map(acks(), fn ack -> hd(ack.message_id) end)
      assert first.ack_set == [0b1010]
      assert second.ack_set == [0b1000]
    end

    test "leaves a deferred entry unacknowledged until something passes it" do
      state = deliver_unbatched(cumulative(%{"a" => :defer}), "a")
      assert [] == acks()

      deliver_unbatched(state, "b", entry: @entry + 1)

      assert [ack] = acks()
      assert [%{entryId: 43}] = ack.message_id
    end

    test "sends nothing for a message that does not move the cursor on" do
      # "a" and "b" both take the cursor to the entry before this one, so only the first of them
      # is worth a command; "c" then covers the entry itself.
      deliver(cumulative(%{"c" => :defer}), ["a", "b", "c"])

      assert [ack] = acks()
      assert [%{entryId: 41}] = ack.message_id
    end

    test "does not ack an entry the cursor has already passed" do
      state = deliver_unbatched(cumulative(%{}), "b", entry: @entry + 1)
      assert [%{message_id: [%{entryId: 43}]}] = acks()

      deliver_unbatched(state, "a")

      assert [] == acks()
    end

    test "does not let a trailing compacted member acknowledge a deferred visible message" do
      for opts <- [[], [batch_index_ack_enabled: true]] do
        deliver(cumulative(%{"a" => :defer}, opts), ["a", "compacted"], compacted_out: [1])

        assert delivered_payloads() == ["a"]
        assert acks() == []
      end
    end

    test "does not let a compacted member advance a batch-index ack past an earlier callback" do
      state = cumulative(%{"a" => :defer, "c" => :defer}, batch_index_ack_enabled: true)

      deliver(state, ["a", "compacted", "c"], compacted_out: [1])

      assert delivered_payloads() == ["a", "c"]
      assert acks() == []
    end

    test "does not initiate a cumulative ack for an entirely compacted batch" do
      deliver(cumulative(%{}), ["a", "b", "c"], compacted_out: [0, 1, 2])

      assert delivered_payloads() == []
      assert acks() == []
    end
  end

  describe "batch index acking" do
    test "uses a batch's index set only while it fits the broker limit" do
      # 2,048 messages need 32 words: 32 * 11 + 128 bytes.
      id = %{batch_id(0) | batch_size: 2048}
      acks = &%{Ack.new(batch_index_ack_enabled: true) | max_ack_size: &1}
      assert {[%{ack_set: [_ | _]}], _} = Ack.record_ack(acks.(480), [id])
      assert {[], _} = Ack.record_ack(acks.(479), [id])
    end

    test "sends partial acknowledgements before a callback stops within a batch" do
      state = worker_state(%{"b" => {:stop, :normal}}, batch_index_ack_enabled: true)

      assert {:stop, :normal, _state} = deliver_result(state, ["a", "b", "c"])

      assert [first, second] = Enum.map(acks(), fn ack -> hd(ack.message_id) end)
      assert first.ack_set == [0b110]
      assert second.ack_set == [0b100]
    end

    test "reports what is still outstanding in the entry as each message is acked" do
      deliver(worker_state(%{}, batch_index_ack_enabled: true), ["a", "b", "c"])

      # Set bits are the messages still owed, clearing as the acks come in.
      assert [first, second, third] = Enum.map(acks(), fn ack -> hd(ack.message_id) end)
      assert first.ack_set == [0b110]
      assert second.ack_set == [0b100]
      assert third.ack_set == []

      assert first.batch_size == 3
      assert third.batch_size == nil
    end

    test "holds the entry back instead when it is turned off" do
      deliver(worker_state(%{}), ["a", "b", "c"])

      assert [ack] = acks()
      assert [%{ack_set: []}] = ack.message_id
    end

    test "spans several words for a batch wider than one, writing int64 as signed" do
      payloads = Enum.map(1..70, &"msg-#{&1}")
      # Everything but message 0 is deferred, so one ack goes out reporting the other 69.
      answers = Map.new(tl(payloads), &{&1, :defer})

      deliver(worker_state(answers, batch_index_ack_enabled: true), payloads)

      assert [ack] = acks()
      assert [%{ack_set: [low, high], batch_size: 70}] = ack.message_id

      # Bits 1..63 of the first word, which sets the sign bit, and 64..69 of the second.
      assert low == -2
      assert high == 0b111111
    end
  end

  describe "a redelivered entry" do
    test "skips the messages it reports as already acknowledged" do
      state = worker_state(%{})

      # Bits set are the messages still outstanding: "a" and "c" were acked before.
      deliver(state, ["a", "b", "c"], ack_set: [0b010])

      assert [received] = delivered_payloads()
      assert received == "b"
    end

    test "spends a permit only on the message it still owed" do
      state = %{
        worker_state(%{})
        | flow_policy: {Flow, :never, []},
          flow_outstanding_permits: 100
      }

      new_state = deliver(state, ["a", "b", "c"], ack_set: [0b010])

      assert new_state.flow_outstanding_permits == 99
    end

    test "reads a set that spans words, and the sign the broker wrote it with" do
      payloads = Enum.map(0..69, &"msg-#{&1}")

      # Bits 1..63 of the first word, which sets its sign bit, and 64..69 of the second: only
      # "msg-0" was acked before.
      state = deliver(worker_state(%{}), payloads, ack_set: [-2, 0b111111])

      assert delivered_payloads() == tl(payloads)

      assert [ack] = acks()
      assert [%{batch_index: nil}] = ack.message_id
      assert state.acks.acked == %{}
    end

    test "delivers everything when the entry carries no set" do
      deliver(worker_state(%{}), ["a", "b", "c"])

      assert delivered_payloads() == ["a", "b", "c"]
    end
  end

  describe "an entry the broker will not deliver in full" do
    test "still completes when part of it was acknowledged before" do
      # Bits set are the messages still owed, so "a" was acked by whoever held the entry before.
      state = deliver(worker_state(%{}), ["a", "b", "c"], ack_set: [0b110])

      assert delivered_payloads() == ["b", "c"]

      # Acking what arrived has to finish the entry: nothing will ever deliver "a" again.
      assert [ack] = acks()
      assert [%{batch_index: nil}] = ack.message_id
      assert state.acks.acked == %{}
    end

    test "waits for a deferred message when another index was acknowledged before redelivery" do
      state = deliver(worker_state(%{"b" => :defer}), ["a", "b", "c"], ack_set: [0b110])

      assert delivered_payloads() == ["b", "c"]
      assert [] == acks()

      assert {:reply, :ok, _state} = Worker.handle_call({:ack, [batch_id(1)]}, self(), state)
      assert [%{message_id: [%{batch_index: nil}]}] = acks()
    end

    test "keeps its full width under batch index acking, so it can still complete" do
      state = worker_state(%{}, batch_index_ack_enabled: true)

      # "a" was acked by whoever held the entry before, so only "b" and "c" are delivered.
      state = deliver(state, ["a", "b", "c"], ack_set: [0b110])

      assert delivered_payloads() == ["b", "c"]

      # batch_size comes from the entry's own metadata, not from how much of it was delivered,
      # so counting "a" off and acking the two that arrived still reaches the whole entry.
      assert [first, second, third] = Enum.map(acks(), fn ack -> hd(ack.message_id) end)
      assert {first.ack_set, first.batch_size} == {[0b110], 3}
      assert {second.ack_set, second.batch_size} == {[0b100], 3}
      assert third.batch_index == nil
      assert state.acks.acked == %{}
    end

    test "buffers skipped messages with the callback's acks for the same entry" do
      state = buffered_worker(batch_index_ack_enabled: true, ack_buffer_size: 2)
      state = deliver(state, ["a", "b", "c"], compacted_out: [1])
      assert [] == acks()
      deliver_unbatched(state, "another", entry: 1)
      assert [ack] = acks()
      assert Enum.sort(ack.message_id) == [message_id(1), message_id()]
    end

    test "still completes when part of it was compacted away" do
      state = deliver(worker_state(%{}), ["a", "b", "c"], compacted_out: [1])

      assert delivered_payloads() == ["a", "c"]

      assert [ack] = acks()
      assert [%{batch_index: nil}] = ack.message_id
      assert state.acks.acked == %{}
    end

    test "is acknowledged when it has nothing left to deliver at all" do
      state = deliver(worker_state(%{}), ["a", "b", "c"], compacted_out: [0, 1, 2])

      assert delivered_payloads() == []

      # No callback runs, so nothing else could ever acknowledge this entry.
      assert [ack] = acks()
      assert [%{batch_index: nil}] = ack.message_id
      assert state.acks.acked == %{}
    end

    test "charges a permit for every message still owed, delivered or not" do
      state = %{
        worker_state(%{})
        | flow_policy: {Flow, :never, []},
          flow_outstanding_permits: 100
      }

      new_state = deliver(state, ["a", "b", "c"], compacted_out: [1], ack_set: [0b011])

      assert delivered_payloads() == ["a"]
      assert new_state.flow_outstanding_permits == 98
    end
  end

  describe "diverting a batch to the dead letter topic" do
    test "acknowledges nothing when the dead letter topic refuses a message of the entry" do
      state = diverting_state(refuse: ["b"])

      assert_raise MatchError, fn -> deliver(state, ["a", "b", "c"], redelivery_count: 1) end

      assert acks() == []
    end

    test "acknowledges nothing when the dead letter producer has gone" do
      state = diverting_state()
      :ok = stop_supervised(ProducerRoot)

      error = assert_raise MatchError, fn -> deliver(state, ["a"], redelivery_count: 1) end

      assert error.term == {:error, {:producer_died, :noproc}}
      assert acks() == []
    end

    test "acknowledges the entry once every message of it has been diverted" do
      state = diverting_state()

      state = deliver(state, ["a", "b", "c"], redelivery_count: 1)

      assert diverted_payloads() == ["a", "b", "c"]
      assert [ack] = acks()
      assert [%{batch_index: nil}] = ack.message_id
      assert state.acks.acked == %{}
    end
  end

  describe "applying the flow policy" do
    test "reports one total for callback-visible and hidden consumption" do
      state = %{worker_state(%{}) | flow_outstanding_permits: 100}

      deliver(state, ["a", "b", "c"], compacted_out: [1], ack_set: [0b011])

      assert delivered_payloads() == ["a"]
      assert permits_reported() == [%{consumed: 2, outstanding: 98}]
    end

    test "counts a delivery diverted in full, which reaches no callback at all" do
      state = %{diverting_state() | flow_outstanding_permits: 100}

      deliver(state, ["a", "b", "c"], redelivery_count: 1)

      assert delivered_payloads() == []
      assert diverted_payloads() == ["a", "b", "c"]
      assert permits_reported() == [%{consumed: 3, outstanding: 97}]
    end

    test "grants what the policy asks for, without asking it again" do
      state = %{
        worker_state(%{})
        | flow_policy: {Flow, :grant_fixed, [self(), 50]},
          flow_outstanding_permits: 100
      }

      new_state = deliver(state, ["a"])

      assert permits_reported() == [%{consumed: 1, outstanding: 99}]
      assert new_state.flow_outstanding_permits == 149

      assert [flow] = flow_commands()
      assert flow.messagePermits == 50
    end

    test "the :auto policy refills a consumer that has reached its threshold" do
      state = %{
        worker_state(%{})
        | flow_policy: :auto,
          flow_threshold: 50,
          flow_refill: 50,
          flow_outstanding_permits: 51
      }

      new_state = deliver(state, ["a", "b", "c"])

      assert new_state.flow_outstanding_permits == 98
      assert [%Binary.CommandFlow{messagePermits: 50}] = flow_commands()
    end

    test "the :auto policy leaves a consumer above its threshold alone" do
      state = %{
        worker_state(%{})
        | flow_policy: :auto,
          flow_threshold: 50,
          flow_refill: 50,
          flow_outstanding_permits: 100
      }

      new_state = deliver(state, ["a", "b", "c"])

      assert new_state.flow_outstanding_permits == 97
      assert flow_commands() == []
    end

    test "a policy that grants nothing never refills, however low the window gets" do
      state = %{worker_state(%{}) | flow_policy: {Flow, :never, []}, flow_outstanding_permits: 3}

      new_state = deliver(state, ["a", "b", "c"])

      assert new_state.flow_outstanding_permits == 0
      assert flow_commands() == []
    end
  end

  ## Helpers

  # A consumer whose dead letter producer is the stub above, past its redelivery limit.
  defp diverting_state(opts \\ []) do
    worker = start_supervised!({DeadLetterProducer, {Keyword.get(opts, :refuse, []), self()}})
    producer = start_supervised!({ProducerRoot, worker})
    table = :ets.new(:dead_letter, [:set, :protected])
    :ets.insert(table, {:producer, producer})
    dead_letter = %DeadLetter{topic: "dlq", subscription: "order-service", max_redelivery: 1, table: table}

    # A failed divert is nacked, so the consumer needs an interval for it to come back at all.
    %{worker_state(%{}, redelivery_interval: 1000) | dead_letter: dead_letter}
  end

  defp diverted_payloads(acc \\ []) do
    receive do
      {:diverted, payload} -> diverted_payloads([payload | acc])
    after
      0 -> Enum.reverse(acc)
    end
  end

  defp send_with_limit(ids, limit, opts) do
    broker = start_supervised!({BrokerStub, {self(), max_message_size: limit}})
    state = %{buffered_worker(opts) | broker_pid: broker}
    {:noreply, state, _} = Worker.handle_continue(:send_initial_flow, state)
    assert_receive {:broker_cast, {:send_frame, flow}}
    assert {:ok, %Binary.CommandFlow{}} = Pulsar.Protocol.decode(flow)

    {:reply, :ok, _} = Worker.handle_call({:ack, ids}, :from, state)
    # The stub forwards all preceding casts before answering the call.
    ^limit = Pulsar.Broker.get_max_message_size(broker)
    receive_ack_frames(limit)
  end

  defp receive_ack_frames(limit) do
    receive do
      {:broker_cast, {:send_frame, frame}} ->
        assert byte_size(frame) <= limit
        assert {:ok, %Binary.CommandAck{message_id: ids}} = Pulsar.Protocol.decode(frame)
        [ids | receive_ack_frames(limit)]
    after
      0 -> []
    end
  end

  defp buffered_worker(opts) do
    opts =
      Options.validate!([topic: @topic, subscription_name: "order-service", callback_module: Callback] ++ opts)

    {:ok, state, _} = Worker.init(opts)
    %{state | broker_pid: self(), callback_state: %{}, flow_policy: {Flow, :report, [self()]}}
  end

  defp worker_state(answers, opts \\ []) do
    {ack_opts, opts} = Keyword.split(opts, [:batch_index_ack_enabled, :ack_type])

    struct(
      Worker,
      [
        acks: Ack.new(ack_opts),
        ack_buffer: AckBuffer.new(ack_buffer_size: 1, ack_flush_interval_ms: 100),
        topic: @topic,
        base_topic: @topic,
        subscription_name: "order-service",
        subscription_type: :shared,
        callback_module: Callback,
        callback_state: answers,
        broker_pid: self(),
        consumer_id: 1,
        flow_policy: {Flow, :report, [self()]},
        flow_initial: 0
      ] ++ opts
    )
  end

  # Broker commands are casts, so they arrive in the test process mailbox.
  defp deliver(state, payloads, opts \\ []) do
    {:noreply, new_state} = deliver_result(state, payloads, opts)
    new_state
  end

  defp deliver_result(state, payloads, opts \\ []) do
    command = %Binary.CommandMessage{
      consumer_id: 1,
      message_id: message_id(),
      redelivery_count: Keyword.get(opts, :redelivery_count, 0),
      ack_set: Keyword.get(opts, :ack_set, [])
    }

    metadata = %Binary.MessageMetadata{
      producer_name: "orders-api",
      sequence_id: 0,
      publish_time: 0,
      compression: :NONE,
      num_messages_in_batch: length(payloads)
    }

    compacted_out = Keyword.get(opts, :compacted_out, [])

    payload =
      payloads
      |> Enum.with_index()
      |> Enum.map(fn {payload, index} -> encode_single_message(payload, index in compacted_out) end)
      |> :erlang.iolist_to_binary()

    Worker.handle_info({:broker_message, Delivery.message(command, metadata, payload)}, state)
  end

  defp deliver_unbatched(state, payload, opts \\ []) do
    {:noreply, new_state} = Worker.handle_info(unbatched_delivery(payload, opts), state)
    new_state
  end

  defp unbatched_delivery(payload, opts) do
    command = %Binary.CommandMessage{
      consumer_id: 1,
      message_id: message_id(Keyword.get(opts, :entry, @entry)),
      redelivery_count: Keyword.get(opts, :redelivery_count, 0)
    }

    # No batch framing, so unwrapping falls back to the payload as it stands.
    metadata = %Binary.MessageMetadata{
      producer_name: "orders-api",
      sequence_id: 0,
      publish_time: 0,
      compression: :NONE,
      num_messages_in_batch: 0
    }

    {:broker_message, Delivery.message(command, metadata, payload)}
  end

  defp message_id(entry \\ @entry) do
    %Binary.MessageIdData{ledgerId: @ledger, entryId: entry, partition: -1, batch_index: nil}
  end

  defp batch_id(index) do
    %{message_id() | batch_index: index, batch_size: 3}
  end

  defp encode_single_message(payload, compacted_out) do
    metadata =
      Binary.SingleMessageMetadata.encode(%Binary.SingleMessageMetadata{
        payload_size: byte_size(payload),
        compacted_out: compacted_out
      })

    <<byte_size(metadata)::32, metadata::binary, payload::binary>>
  end

  defp acks do
    Enum.filter(receive_commands(), &match?(%Binary.CommandAck{}, &1))
  end

  defp flow_commands do
    Enum.filter(receive_commands(), &match?(%Binary.CommandFlow{}, &1))
  end

  defp delivered_payloads(acc \\ []) do
    receive do
      {:delivered, payload} -> delivered_payloads([payload | acc])
    after
      0 -> Enum.reverse(acc)
    end
  end

  defp permits_reported(acc \\ []) do
    receive do
      {:permits, flow} -> permits_reported([flow | acc])
    after
      0 -> Enum.reverse(acc)
    end
  end

  defp receive_commands(acc \\ []) do
    receive do
      {:"$gen_cast", {:send_frame, frame}} ->
        {:ok, command} = Pulsar.Protocol.decode(frame)
        receive_commands([command | acc])
    after
      0 -> Enum.reverse(acc)
    end
  end
end
