defmodule Pulsar.Consumer.Worker do
  @moduledoc false

  use GenServer, restart: :transient

  alias Pulsar.Consumer.Ack
  alias Pulsar.Consumer.AckBuffer
  alias Pulsar.Consumer.ChunkedMessageContext
  alias Pulsar.Consumer.DeadLetter
  alias Pulsar.Consumer.Decoder
  alias Pulsar.Consumer.Dispatch
  alias Pulsar.Consumer.Flow
  alias Pulsar.Consumer.Subscription
  alias Pulsar.Protocol.Binary.Pulsar.Proto, as: Binary
  alias Pulsar.Schema

  require Flow
  require Logger

  defstruct [
    :client,
    :topic,
    :base_topic,
    :partition,
    :segment,
    # A segment that wraps a regular topic, which is read as a classic consumer reads it.
    {:regular_topic?, false},
    :connection_slot,
    :subscription_name,
    :subscription_type,
    :consumer_id,
    :consumer_name,
    :callback_module,
    :init_args,
    :callback_state,
    :callback_timeout,
    :broker_pid,
    :broker_monitor,
    :subscribe_timer,
    {:ready, false},
    # A change of the active consumer that came before the callback could be told of it.
    :withheld_activity,
    :flow_policy,
    :flow_initial,
    :flow_threshold,
    :flow_refill,
    {:flow_outstanding_permits, 0},
    :initial_position,
    :durable,
    :force_create_topic,
    :read_compacted,
    :start_message_id,
    :start_timestamp,
    # Set once the start position has been sought; see Pulsar.Topology.Root.
    :seek_latch,
    :acks,
    :ack_buffer,
    :redelivery_interval,
    :dead_letter,
    {:chunked_message_contexts, %{}},
    :max_pending_chunked_messages,
    :expire_incomplete_chunked_message_after,
    :chunk_cleanup_interval,
    :schema,
    :schema_version
  ]

  @type flow_mfa :: {module(), atom(), [term()]}

  @type t :: %__MODULE__{
          topic: String.t(),
          base_topic: String.t(),
          partition: non_neg_integer() | nil,
          segment: non_neg_integer() | nil,
          regular_topic?: boolean(),
          connection_slot: non_neg_integer(),
          subscription_name: String.t(),
          subscription_type: atom(),
          consumer_id: integer(),
          consumer_name: String.t() | nil,
          callback_module: module(),
          init_args: term(),
          callback_state: term(),
          callback_timeout: integer() | :hibernate | nil,
          broker_pid: pid(),
          broker_monitor: reference(),
          subscribe_timer: reference() | nil,
          ready: boolean(),
          withheld_activity: :became_active | :became_passive | nil,
          flow_policy: :auto | flow_mfa(),
          flow_initial: non_neg_integer(),
          flow_threshold: non_neg_integer(),
          flow_refill: non_neg_integer(),
          flow_outstanding_permits: integer(),
          initial_position: atom(),
          force_create_topic: boolean(),
          start_message_id: {non_neg_integer(), non_neg_integer()},
          start_timestamp: non_neg_integer(),
          seek_latch: :atomics.atomics_ref() | nil,
          acks: Ack.t(),
          ack_buffer: AckBuffer.t() | nil,
          redelivery_interval: non_neg_integer() | nil,
          dead_letter: DeadLetter.t() | nil,
          chunked_message_contexts: %{optional(String.t()) => ChunkedMessageContext.t()},
          max_pending_chunked_messages: non_neg_integer(),
          expire_incomplete_chunked_message_after: non_neg_integer(),
          schema: Schema.t() | nil,
          schema_version: binary() | nil
        }

  ## Public API

  @doc """
  Starts one consumer process.

  Takes `Pulsar.Consumer`'s options, already validated against `Pulsar.Consumer.Options`
  and given the `:name` of this worker within its topology.
  """
  def start_link(opts), do: GenServer.start_link(__MODULE__, opts)

  @doc """
  Returns the fully resolved topic this consumer is subscribed to.

  For partitioned topics, this returns the specific partition topic
  (e.g. `persistent://public/default/my-topic-partition-0`) rather than
  the base topic name it was started with.
  """
  @spec topic(GenServer.server()) :: String.t()
  def topic(consumer) do
    GenServer.call(consumer, :topic)
  end

  @doc """
  Grants this worker more flow permits. Backs `Pulsar.Consumer.send_flow/3`.
  """
  @spec send_flow(pid(), pos_integer()) :: :ok | {:error, term()}
  def send_flow(consumer, permits) when Flow.is_grant(permits) do
    GenServer.call(consumer, {:send_flow, permits})
  end

  ## GenServer Callbacks

  @impl true
  def init(opts) do
    # A worker is taken out of the tree by its parent rather than by exiting, and an untrapped
    # child is killed outright by that - skipping terminate/2, and with it the callback's.
    Process.flag(:trap_exit, true)

    state = Subscription.init(__MODULE__, opts)

    state = %{state | ack_buffer: AckBuffer.new(opts)}

    Logger.debug("Starting consumer for topic #{state.topic}")

    startup_delay_ms = Keyword.fetch!(opts, :startup_delay_ms)
    startup_jitter_ms = Keyword.fetch!(opts, :startup_jitter_ms)

    if startup_delay_ms + startup_jitter_ms > 0 do
      {:ok, state, {:continue, {:startup_delay, startup_delay_ms, startup_jitter_ms}}}
    else
      {:ok, state, {:continue, :subscribe}}
    end
  end

  @impl true
  def handle_continue({:startup_delay, base_delay_ms, jitter_ms}, state) do
    jitter = if jitter_ms > 0, do: :rand.uniform(jitter_ms), else: 0
    total_delay_ms = base_delay_ms + jitter
    Logger.debug("Consumer waiting #{total_delay_ms}ms (base: #{base_delay_ms}ms, jitter: #{jitter}ms)")
    timer = :erlang.start_timer(total_delay_ms, self(), {:subscribe, 0})

    {:noreply, %{state | subscribe_timer: timer}}
  end

  def handle_continue(:subscribe, state) do
    attempt_subscribe(state, 0)
  end

  def handle_continue({:seek_subscription, backoff}, state) do
    {message_id, timestamp} =
      if sought?(state), do: {nil, nil}, else: {state.start_message_id, state.start_timestamp}

    case maybe_seek_subscription(state.broker_pid, state.consumer_id, message_id, timestamp) do
      {:ok, :skipped} ->
        {:noreply, state, {:continue, :send_initial_flow}}

      {:ok, _response} ->
        {:noreply, state, {:continue, {:resubscribe, backoff}}}

      {:error, {:UnknownError, "Reset subscription to publish time error: Failed to fence subscription"}} ->
        {:noreply, state, {:continue, {:resubscribe, backoff}}}

      {:error, reason} ->
        retry = Subscription.retry_or_stop(state, reason, backoff)
        state |> close_consumer() |> subscribe_later(retry)
    end
  end

  def handle_continue({:resubscribe, backoff}, state) do
    receive do
      # When sending a Seek, we expect the broker to send a CloseConsumer
      {:broker_message, %Binary.CommandCloseConsumer{}} ->
        # The cursor has moved, by this seek or by another consumer's that it could not fence.
        if state.seek_latch, do: :atomics.put(state.seek_latch, 1, 1)

        case Pulsar.Broker.send_request(state.broker_pid, Subscription.command(state)) do
          {:ok, _response} ->
            {:noreply, state, {:continue, :send_initial_flow}}

          {:error, reason} ->
            subscribe_later(state, Subscription.retry_or_stop(state, reason, backoff))
        end
    after
      1_000 ->
        retry = Subscription.retry_or_stop(state, :no_close_consumer, backoff)
        state |> close_consumer() |> subscribe_later(retry)
    end
  end

  def handle_continue(:send_initial_flow, state) do
    result =
      if state.flow_initial > 0 do
        Flow.grant(state, state.flow_initial)
      else
        {:ok, state}
      end

    case result do
      {:ok, _state} ->
        broker_monitor = Process.monitor(state.broker_pid)
        max_ack_size = Pulsar.Broker.get_max_message_size(state.broker_pid) || Pulsar.Protocol.default_max_frame_size()
        schedule_redelivery(state.redelivery_interval)
        schedule_chunk_cleanup(state.chunk_cleanup_interval)

        {:noreply,
         %{
           state
           | broker_monitor: broker_monitor,
             acks: %{state.acks | max_ack_size: max_ack_size},
             flow_outstanding_permits: state.flow_initial
         }, {:continue, :init_callback}}

      {:error, reason} ->
        {:stop, reason, state}
    end
  end

  def handle_continue(:init_callback, state) do
    case Dispatch.init(%{state | init_args: nil}, state.init_args) do
      {:ok, %__MODULE__{withheld_activity: nil} = state} -> {:noreply, state}
      {:ok, state} -> callback_result(Dispatch.notify(%{state | withheld_activity: nil}, state.withheld_activity))
      {:error, reason} -> {:stop, reason, state}
    end
  end

  def handle_continue({:callback, term}, state), do: callback_result(Dispatch.continue(term, state))

  # A private flush, even one already in transit when canceled, must not count as
  # activity for a callback's timeout or hibernation. Any other message cancels them.
  @impl true
  def handle_info({:timeout, timer, {:flush_acks, tag}}, %{ack_buffer: %AckBuffer{tag: tag} = buffer} = state) do
    state = send_buffered(state, AckBuffer.expire(buffer, timer))

    case state.callback_timeout do
      nil -> {:noreply, state}
      :hibernate -> {:noreply, state, :hibernate}
      deadline -> {:noreply, state, max(deadline - System.monotonic_time(:millisecond), 0)}
    end
  end

  def handle_info(message, %{callback_timeout: timeout} = state) when timeout != nil,
    do: handle_info(message, %{state | callback_timeout: nil})

  # The broker disconnects a consumer before moving its cursor, so a refused seek can leave this
  # behind once the worker has already let go of its subscription.
  @impl true
  def handle_info({:broker_message, %Binary.CommandCloseConsumer{}}, %__MODULE__{broker_pid: nil} = state),
    do: {:noreply, state}

  def handle_info({:broker_message, %Binary.CommandCloseConsumer{}}, state) do
    {:stop, :broker_close_requested, %{state | ack_buffer: nil}}
  end

  def handle_info({:broker_message, %Binary.CommandActiveConsumerChange{is_active: true}}, state) do
    Logger.info("Consumer #{state.consumer_id} became the active consumer for subscription #{state.subscription_name}")

    notify_activity(state, :became_active)
  end

  def handle_info({:broker_message, %Binary.CommandActiveConsumerChange{is_active: is_active}}, state)
      when is_active in [false, nil] do
    Logger.info("Consumer #{state.consumer_id} became a passive consumer for subscription #{state.subscription_name}")

    notify_activity(state, :became_passive)
  end

  # A sealed segment that has been read to its end. The scalable topic goes on in the segments
  # that replaced it, so the callback is not told; the worker stays until the segment leaves the
  # layout, so that acknowledgements for messages it delivered still reach the broker.
  def handle_info({:broker_message, %Binary.CommandReachedEndOfTopic{}}, %__MODULE__{segment: segment} = state)
      when is_integer(segment) do
    Logger.debug("Consumer #{state.consumer_id} drained sealed segment #{segment} of #{state.base_topic}")

    {:noreply, state}
  end

  def handle_info({:broker_message, %Binary.CommandReachedEndOfTopic{}}, state) do
    Logger.info("Consumer #{state.consumer_id} reached the end of terminated topic #{state.topic}")

    callback_result(Dispatch.notify(state, :reached_end_of_topic))
  end

  def handle_info({:broker_message, message_data}, state) do
    {messages, skipped_ids, permits_consumed, chunks} =
      Decoder.decode(
        message_data,
        state.chunked_message_contexts,
        state.max_pending_chunked_messages,
        fn -> Subscription.metadata(state) end
      )

    # Individual acknowledgement counts skipped messages off so the local batch tally can
    # complete. A cumulative acknowledgement follows Java's more conservative rule: filtering
    # a message from delivery does not itself move the subscription cursor. A later visible ack
    # can still pass and therefore cover it.
    new_state =
      %{state | chunked_message_contexts: chunks}
      |> Flow.consume(permits_consumed)
      |> record_skipped_ids(skipped_ids)

    result =
      case divert(new_state, messages) do
        {:divert, redelivery_count} -> {:continue, send_batch_to_dead_letter(new_state, messages, redelivery_count)}
        :deliver -> process_messages_normally(new_state, messages)
      end

    case result do
      {:continue, new_state} -> {:noreply, Flow.refill(new_state, permits_consumed)}
      {:stop, reason, new_state} -> {:stop, reason, new_state}
    end
  end

  def handle_info(:trigger_redelivery, state) do
    new_state =
      case Ack.take_nacked(state.acks) do
        {[], _acks} ->
          state

        {entry_ids, acks} ->
          state = flush_acks(state)
          request_redelivery(state, entry_ids)
          %{state | acks: acks}
      end

    schedule_redelivery(state.redelivery_interval)
    {:noreply, new_state}
  end

  @impl true
  def handle_info(:cleanup_expired_chunks, state) do
    chunks =
      Decoder.expire(
        state.chunked_message_contexts,
        state.expire_incomplete_chunked_message_after,
        fn -> Subscription.metadata(state) end
      )

    new_state = %{state | chunked_message_contexts: chunks}
    schedule_chunk_cleanup(state.chunk_cleanup_interval)
    {:noreply, new_state}
  end

  @impl true
  def handle_info(
        {:DOWN, monitor_ref, :process, broker_pid, reason},
        %__MODULE__{broker_monitor: monitor_ref, broker_pid: broker_pid} = state
      ) do
    Logger.info("Broker #{inspect(broker_pid)} crashed: #{inspect(reason)}, consumer will restart")

    {:stop, :broker_crashed, %{state | ack_buffer: nil}}
  end

  @impl true
  def handle_info({:timeout, timer, {:subscribe, backoff}}, %__MODULE__{subscribe_timer: timer} = state)
      when is_reference(timer) do
    attempt_subscribe(%{state | subscribe_timer: nil}, backoff)
  end

  # Trapping exits solely to run terminate/2 must preserve the exit reason an untrapped process
  # would receive. In particular, transient children must remain stopped after a linked shutdown.
  def handle_info({:EXIT, _pid, :normal}, state), do: {:noreply, state}

  # A subscribe that failed or timed out leaves the worker listed on its connection, so that it
  # closes a subscription the broker completes late. Only the one it is subscribed through counts.
  def handle_info({:EXIT, broker_pid, :broker_disconnected}, %{broker_pid: broker_pid} = state) do
    Logger.info("Broker #{inspect(broker_pid)} disconnected, consumer will restart")
    {:stop, :broker_disconnected, %{state | ack_buffer: nil}}
  end

  def handle_info({:EXIT, _pid, :broker_disconnected}, state), do: {:noreply, state}

  def handle_info({:EXIT, pid, reason}, state) do
    Logger.info("#{inspect(pid)} exited: #{inspect(reason)}, consumer stopping")

    {:stop, reason, state}
  end

  def handle_info(message, state), do: callback_result(Dispatch.handle_info(message, state))

  defp divert(%__MODULE__{dead_letter: nil}, _messages), do: :deliver

  defp divert(%__MODULE__{dead_letter: dead_letter}, messages) do
    redelivery_count = batch_redelivery_count(messages)

    if redelivery_count >= dead_letter.max_redelivery, do: {:divert, redelivery_count}, else: :deliver
  end

  # One delivery diverts as a whole: a batch arrives as a single broker command and a chunked
  # message answers the maximum across its chunks, so every message built from it carries the
  # same redelivery count.
  defp batch_redelivery_count(messages) do
    messages
    |> Enum.map(&Pulsar.Message.redelivery_count/1)
    |> Enum.max(fn -> 0 end)
  end

  defp send_batch_to_dead_letter(state, messages, redelivery_count) do
    Logger.warning(
      "Redelivery count of #{redelivery_count} reached max redelivery of " <>
        "#{state.dead_letter.max_redelivery}, diverting to the dead letter topic"
    )

    state =
      Enum.reduce(messages, state, fn %Pulsar.Message{} = message, acc_state ->
        :ok = DeadLetter.publish(acc_state.dead_letter, message, origin_topic(acc_state))
        ack_now(acc_state, List.wrap(message.message_id), Decoder.wire_validation_error(message))
      end)

    :telemetry.execute(
      [:pulsar, :consumer, :dead_letter, :diverted],
      %{count: length(messages)},
      dead_letter_metadata(state, redelivery_count)
    )

    state
  end

  # A partition is the topic a classic consumer's message was published to. A segment comes and
  # goes with splits and merges, so a queue consumer's message names the topic it consumes.
  defp origin_topic(%__MODULE__{segment: segment} = state) when is_integer(segment), do: state.base_topic
  defp origin_topic(%__MODULE__{} = state), do: state.topic

  defp dead_letter_metadata(state, redelivery_count) do
    state
    |> Subscription.metadata()
    |> Map.merge(%{dead_letter_topic: state.dead_letter.topic, redelivery_count: redelivery_count})
  end

  defp process_messages_normally(state, messages) do
    {outcome, new_state, acked_ids, nacked_ids} =
      if fresh_batch?(messages, state.acks) do
        process_batch(messages, state, state.callback_state, [])
      else
        process_messages(messages, state, [], [])
      end

    if nacked_ids != [] do
      :telemetry.execute(
        [:pulsar, :consumer, :message, :nacked],
        %{count: length(nacked_ids)},
        Subscription.metadata(state)
      )
    end

    new_state =
      new_state
      |> buffer_batch(acked_ids)
      |> track_nacked(nacked_ids)

    case outcome do
      :continue -> {:continue, new_state}
      {:stop, reason} -> {:stop, reason, new_state}
    end
  end

  defp request_redelivery(state, entry_ids) do
    redeliver_command = %Binary.CommandRedeliverUnacknowledgedMessages{
      consumer_id: state.consumer_id,
      message_ids: entry_ids
    }

    case Pulsar.Broker.send_command(state.broker_pid, redeliver_command) do
      :ok ->
        Logger.warning("Requested redelivery of #{length(entry_ids)} NACKed messages")

        :telemetry.execute(
          [:pulsar, :consumer, :redelivery, :requested],
          %{count: length(entry_ids)},
          Subscription.metadata(state)
        )

      {:error, reason} ->
        Logger.error("Failed to send command #{inspect(redeliver_command)}: #{inspect(reason)}")
    end
  end

  defp track_nacked(state, []), do: state

  # Nothing fires :trigger_redelivery without an interval, so the entry is not coming back and
  # its tally is deliberately kept: acking the message later still completes it.
  defp track_nacked(%__MODULE__{redelivery_interval: nil} = state, nacked_ids) do
    Logger.debug("NACKed #{length(nacked_ids)} message(s), but no redelivery_interval configured")
    state
  end

  # Forgetting an entry's tally would let a later ACK replace its buffered mask.
  defp track_nacked(%__MODULE__{} = state, nacked_ids) do
    %{flush_acks(state) | acks: Ack.record_nack(state.acks, nacked_ids)}
  end

  defp record_skipped_ids(%__MODULE__{acks: %Ack{ack_type: :cumulative}} = state, _skipped_ids), do: state
  defp record_skipped_ids(%__MODULE__{} = state, skipped_ids), do: buffer_acks(state, skipped_ids)

  defp buffer_acks(state, message_ids) do
    if AckBuffer.eligible?(message_ids) do
      {acks, result} = AckBuffer.add(state.ack_buffer, state.acks, message_ids)
      send_buffered(%{state | acks: acks}, result)
    else
      ack_now(state, message_ids)
    end
  end

  # Records the acks of one batch together, and without counting them when they are all of it.
  defp buffer_batch(state, []), do: state

  defp buffer_batch(state, [%{batch_size: size} = id | _] = ids) when length(ids) == size,
    do: buffer_acks(state, [Ack.entry_id(id)])

  defp buffer_batch(state, ids), do: buffer_acks(state, ids)

  defp ack_now(state, message_ids, validation_error \\ nil) do
    {to_send, acks} = Ack.record_ack(state.acks, message_ids)
    state = %{state | acks: acks}
    if to_send == [], do: state, else: send_ack(flush_acks(state), to_send, validation_error)
  end

  defp flush_acks(state), do: send_buffered(state, AckBuffer.take(state.ack_buffer))

  defp send_buffered(state, {[], buffer}), do: %{state | ack_buffer: buffer}
  defp send_buffered(state, {ids, buffer}), do: send_ack(%{state | ack_buffer: buffer}, ids, nil)

  @max_ack_frame_entries 10_000

  defp send_ack(state, message_ids, validation_error) do
    message_ids
    |> Enum.chunk_every(@max_ack_frame_entries)
    |> Enum.each(&send_ack_frame(state, &1, validation_error))

    state
  end

  defp send_ack_frame(state, message_ids, validation_error) do
    command = Subscription.ack_command(state, message_ids, validation_error)

    case Pulsar.Broker.send_command(state.broker_pid, command, state.acks.max_ack_size) do
      :ok ->
        :ok

      {:error, :message_too_large} when length(message_ids) > 1 ->
        {left, right} = Enum.split(message_ids, div(length(message_ids), 2))
        send_ack_frame(state, left, validation_error)
        send_ack_frame(state, right, validation_error)

      {:error, reason} ->
        Logger.error("Failed to send command #{inspect(command)}: #{inspect(reason)}")
    end
  end

  defp fresh_batch?([%{message_id: id}, _ | _], acks), do: Ack.awaits_batch?(acks, id)
  defp fresh_batch?(_messages, _acks), do: false

  # A malformed batch arrives as one invalid message. With multiple messages, only the
  # callback state changes until a callback does something other than acknowledge.
  defp process_batch([], state, callback_state, ids), do: {:continue, %{state | callback_state: callback_state}, ids, []}

  defp process_batch([message | rest] = messages, state, callback_state, ids) do
    case state.callback_module.handle_message(message, callback_state) do
      {:ok, next} -> process_batch(rest, state, next, [message.message_id | ids])
      result -> process_result(result, messages, state, ids, [])
    end
  end

  defp process_messages([], state, acked_ids, nacked_ids), do: {:continue, state, acked_ids, nacked_ids}

  defp process_messages([message | _] = messages, state, acked_ids, nacked_ids) do
    process_result(Dispatch.message(state, message), messages, state, acked_ids, nacked_ids)
  end

  defp process_result(result, [message | rest], state, acked_ids, nacked_ids) do
    message_ids_list = List.wrap(message.message_id)

    case result do
      {:ok, new_callback_state} ->
        state = %{state | callback_state: new_callback_state}

        cond do
          not Pulsar.Message.valid?(message) ->
            state = ack_now(state, message_ids_list, Decoder.wire_validation_error(message))
            process_messages(rest, state, acked_ids, nacked_ids)

          Ack.awaits_batch?(state.acks, message.message_id) ->
            process_messages(rest, state, [message.message_id | acked_ids], nacked_ids)

          true ->
            process_messages(rest, buffer_acks(state, message_ids_list), acked_ids, nacked_ids)
        end

      {:noreply, new_callback_state} ->
        process_messages(rest, %{state | callback_state: new_callback_state}, acked_ids, nacked_ids)

      {:error, reason, new_callback_state} ->
        redelivery_count = Pulsar.Message.redelivery_count(message)

        Logger.warning(
          "Message processing failed: #{inspect(reason)}, tracking for redelivery (count: #{redelivery_count})"
        )

        process_messages(rest, %{state | callback_state: new_callback_state}, acked_ids, message_ids_list ++ nacked_ids)

      {:stop, reason, new_callback_state} ->
        # Do not force an entry-level ack for a partial batch: that would also acknowledge the
        # unread suffix. The normal ledger sends the prefix only when batch-index acks are enabled.
        state = buffer_batch(state, acked_ids)
        state = ack_now(state, message_ids_list, Decoder.wire_validation_error(message))
        {{:stop, reason}, %{state | callback_state: new_callback_state}, [], nacked_ids}
    end
  end

  # A flush repeats the callback's last timeout: the time left of it, or :hibernate.
  defp callback_result({:reply, reply, state, timeout}) when is_integer(timeout) or timeout == :hibernate,
    do: {:reply, reply, remember_timeout(state, timeout), timeout}

  defp callback_result({:noreply, state, timeout}) when is_integer(timeout) or timeout == :hibernate,
    do: {:noreply, remember_timeout(state, timeout), timeout}

  defp callback_result(result), do: result

  defp remember_timeout(state, :hibernate), do: %{state | callback_timeout: :hibernate}

  defp remember_timeout(state, timeout) do
    %{state | callback_timeout: System.monotonic_time(:millisecond) + timeout}
  end

  # A subscribe that timed out may still complete. The broker then names the active consumer before
  # the worker has subscribed again, and does not name it again once the worker has.
  defp notify_activity(%__MODULE__{ready: false} = state, activity),
    do: {:noreply, %{state | withheld_activity: activity}}

  defp notify_activity(state, activity), do: callback_result(Dispatch.notify(state, activity))

  @impl true
  def terminate(reason, state) do
    flush_acks(state)
    Dispatch.terminate(reason, state)
    :ok
  end

  @impl true
  def handle_call(request, from, %{callback_timeout: timeout} = state) when timeout != nil,
    do: handle_call(request, from, %{state | callback_timeout: nil})

  def handle_call(:ready?, _from, state), do: {:reply, state.ready, state}

  def handle_call(:topic, _from, state) do
    {:reply, state.topic, state}
  end

  def handle_call(request, _from, %__MODULE__{broker_pid: nil} = state)
      when elem(request, 0) in [:send_flow, :ack, :nack] do
    {:reply, {:error, :not_ready}, state}
  end

  def handle_call({:send_flow, permits}, _from, state) do
    case Flow.grant(state, permits) do
      {:ok, state} -> {:reply, :ok, state}
      error -> {:reply, error, state}
    end
  end

  def handle_call({:ack, message_ids}, _from, state) when is_list(message_ids) do
    {:reply, :ok, buffer_acks(state, message_ids)}
  end

  def handle_call({:nack, message_ids}, _from, state) when is_list(message_ids) do
    if message_ids != [] do
      :telemetry.execute(
        [:pulsar, :consumer, :message, :nacked],
        %{count: length(message_ids)},
        Subscription.metadata(state)
      )
    end

    {:reply, :ok, track_nacked(state, message_ids)}
  end

  def handle_call(request, from, state), do: callback_result(Dispatch.handle_call(request, from, state))

  @impl true
  def handle_cast(request, state), do: callback_result(Dispatch.handle_cast(request, %{state | callback_timeout: nil}))

  ## Private Functions

  defp attempt_subscribe(state, backoff) do
    case Subscription.attempt(state, [], backoff) do
      {:ok, broker_pid} -> {:noreply, %{state | broker_pid: broker_pid}, {:continue, {:seek_subscription, backoff}}}
      retry_or_stop -> subscribe_later(state, retry_or_stop)
    end
  end

  defp subscribe_later(state, {:retry, wait}) do
    timer = :erlang.start_timer(wait, self(), {:subscribe, wait})
    {:noreply, %{state | broker_pid: nil, subscribe_timer: timer}}
  end

  defp subscribe_later(state, {:stop, reason}), do: {:stop, reason, state}

  # A seek the broker refuses before disconnecting the consumer leaves the consumer holding the
  # subscription. One it will not close stays registered, so that the connection closes it if the
  # worker exits.
  defp close_consumer(%__MODULE__{broker_pid: broker_pid, consumer_id: consumer_id} = state) do
    case Pulsar.Broker.send_request(broker_pid, %Binary.CommandCloseConsumer{consumer_id: consumer_id}) do
      {:ok, _response} -> Pulsar.Broker.forget_consumer(broker_pid, consumer_id)
      {:error, _reason} -> :ok
    end

    state
  catch
    :exit, _reason -> state
  end

  defp sought?(%__MODULE__{seek_latch: nil}), do: false
  defp sought?(%__MODULE__{seek_latch: latch}), do: :atomics.get(latch, 1) == 1

  defp maybe_seek_subscription(_broker_pid, _consumer_id, nil, nil) do
    {:ok, :skipped}
  end

  defp maybe_seek_subscription(broker_pid, consumer_id, message_id, timestamp) do
    message_id =
      case message_id do
        nil -> nil
        {ledger, entry} -> %Binary.MessageIdData{ledgerId: ledger, entryId: entry}
      end

    Pulsar.Broker.send_request(broker_pid, %Binary.CommandSeek{
      consumer_id: consumer_id,
      message_id: message_id,
      message_publish_time: timestamp
    })
  end

  defp schedule_redelivery(nil), do: :ok

  defp schedule_redelivery(interval) when is_integer(interval) and interval > 0 do
    Process.send_after(self(), :trigger_redelivery, interval)
    :ok
  end

  defp schedule_chunk_cleanup(false), do: :ok

  defp schedule_chunk_cleanup(interval) when is_integer(interval) and interval > 0 do
    Process.send_after(self(), :cleanup_expired_chunks, interval)
    :ok
  end
end
