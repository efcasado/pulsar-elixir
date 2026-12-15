defmodule Pulsar.Consumer.Worker do
  @moduledoc false

  use GenServer

  alias Pulsar.Consumer.Ack
  alias Pulsar.Consumer.AckGroup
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
    :idle_deadline,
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
    :ack_group,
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
          idle_deadline: integer() | nil,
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
          ack_group: AckGroup.t() | nil,
          redelivery_interval: non_neg_integer() | nil,
          dead_letter: DeadLetter.t() | nil,
          chunked_message_contexts: %{optional(String.t()) => ChunkedMessageContext.t()},
          max_pending_chunked_messages: non_neg_integer(),
          expire_incomplete_chunked_message_after: non_neg_integer(),
          schema: Schema.t() | nil,
          schema_version: binary() | nil
        }

  ## Public API

  def child_spec(opts) do
    %{
      id: __MODULE__,
      start: {__MODULE__, :start_link, [opts]},
      restart: :transient,
      type: :worker
    }
  end

  @doc """
  Starts one consumer process.

  Takes `Pulsar.Consumer`'s options, already validated against `Pulsar.Consumer.Options`
  and given the `:name` of this worker within its topology.
  """
  def start_link(opts), do: GenServer.start_link(__MODULE__, opts)

  @spec ready?(pid(), timeout()) :: boolean()
  def ready?(consumer, timeout), do: GenServer.call(consumer, :ready?, timeout)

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

  @doc """
  Acknowledges one or more messages, batching a list into a single ACK command.
  Backs `Pulsar.Consumer.ack/2`.
  """
  @spec ack(pid(), Binary.MessageIdData.t() | [Binary.MessageIdData.t()]) :: :ok | {:error, term()}
  def ack(consumer, message_ids) when is_list(message_ids) do
    GenServer.call(consumer, {:ack, message_ids})
  end

  def ack(consumer, message_id) do
    ack(consumer, [message_id])
  end

  @doc """
  Negatively acknowledges one or more messages, tracking them for redelivery when
  `:redelivery_interval` is set. Backs `Pulsar.Consumer.nack/2`.
  """
  @spec nack(pid(), Binary.MessageIdData.t() | [Binary.MessageIdData.t()]) :: :ok | {:error, term()}
  def nack(consumer, message_ids) when is_list(message_ids) do
    GenServer.call(consumer, {:nack, message_ids})
  end

  def nack(consumer, message_id) do
    nack(consumer, [message_id])
  end

  ## GenServer Callbacks

  @impl true
  def init(opts) do
    # A worker is taken out of the tree by its parent rather than by exiting, and an untrapped
    # child is killed outright by that - skipping terminate/2, and with it the callback's.
    Process.flag(:trap_exit, true)

    state = Subscription.init(__MODULE__, opts)

    state = %{state | ack_group: AckGroup.new(opts)}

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
        schedule_redelivery(state.redelivery_interval)
        schedule_chunk_cleanup(state.chunk_cleanup_interval)

        {:noreply,
         %{
           state
           | broker_monitor: broker_monitor,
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
  # activity for a callback's idle timeout. Any other message cancels it as usual.
  @impl true
  def handle_info({:timeout, timer, {:flush_acks, tag}}, %{ack_group: %AckGroup{tag: tag} = group} = state) do
    state = send_group(state, AckGroup.expire(group, timer))

    case state.idle_deadline do
      nil -> {:noreply, state}
      deadline -> {:noreply, state, max(deadline - System.monotonic_time(:millisecond), 0)}
    end
  end

  def handle_info(message, %{idle_deadline: deadline} = state) when is_integer(deadline),
    do: handle_info(message, %{state | idle_deadline: nil})

  # The broker disconnects a consumer before moving its cursor, so a refused seek can leave this
  # behind once the worker has already let go of its subscription.
  @impl true
  def handle_info({:broker_message, %Binary.CommandCloseConsumer{}}, %__MODULE__{broker_pid: nil} = state),
    do: {:noreply, state}

  def handle_info({:broker_message, %Binary.CommandCloseConsumer{}}, state) do
    {:stop, :broker_close_requested, state}
  end

  def handle_info({:broker_message, %Binary.CommandActiveConsumerChange{is_active: true}}, state) do
    Logger.info("Consumer #{state.consumer_id} became the active consumer for subscription #{state.subscription_name}")

    notify_activity(state, :became_active)
  end

  def handle_info({:broker_message, %Binary.CommandActiveConsumerChange{is_active: false}}, state) do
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

    {:stop, :broker_crashed, state}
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
  def handle_info({:EXIT, broker_pid, :broker_disconnected}, %__MODULE__{broker_pid: attached} = state)
      when broker_pid != attached, do: {:noreply, state}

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
        ack_message_ids(acc_state, List.wrap(message.message_id), :immediate, Decoder.wire_validation_error(message))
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

  defp process_messages_normally(state, messages) when is_list(messages) do
    {outcome, new_state, nacked_ids} =
      Enum.reduce_while(messages, {:continue, state, []}, &process_single_message/2)

    if nacked_ids != [] do
      :telemetry.execute(
        [:pulsar, :consumer, :message, :nacked],
        %{count: length(nacked_ids)},
        Subscription.metadata(state)
      )
    end

    new_state = track_nacked(new_state, nacked_ids)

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
    flush_acks(state)
  end

  defp track_nacked(%__MODULE__{} = state, nacked_ids) do
    %{flush_acks(state) | acks: Ack.record_nack(state.acks, nacked_ids)}
  end

  defp record_skipped_ids(state, []), do: state
  defp record_skipped_ids(%__MODULE__{acks: %Ack{ack_type: :cumulative}} = state, _skipped_ids), do: state
  defp record_skipped_ids(%__MODULE__{} = state, skipped_ids), do: ack_message_ids(state, skipped_ids, :immediate)

  defp ack_message_ids(state, message_ids, mode, validation_error \\ nil) do
    {to_send, acks} = Ack.record_ack(state.acks, message_ids)
    state = %{state | acks: acks}

    cond do
      to_send == [] ->
        state

      mode == :group and AckGroup.eligible?(state.ack_group, message_ids) ->
        send_group(state, AckGroup.add(state.ack_group, to_send))

      true ->
        send_ack(flush_acks(state), to_send, validation_error)
    end
  end

  defp flush_acks(state), do: send_group(state, AckGroup.take(state.ack_group))

  defp send_group(state, {:immediate, ids}), do: send_ack(flush_acks(state), ids, nil, :grouped)
  defp send_group(state, {[], group}), do: %{state | ack_group: group}

  defp send_group(state, {ids, group}) do
    send_ack(%{state | ack_group: group}, ids, nil, :grouped)
  end

  defp send_ack(state, message_ids, validation_error, source \\ :immediate) do
    command = Subscription.ack_command(state, message_ids, validation_error)

    with {:error, reason} <- Pulsar.Broker.send_command(state.broker_pid, command) do
      Logger.error("Failed to send command #{inspect(command)}: #{inspect(reason)}")

      if source == :grouped and length(message_ids) > 1, do: send_encodable_acks(state, command)
    end

    state
  end

  # Encoding failed before the cast. Keep the valid ids together in one frame.
  defp send_encodable_acks(state, command) do
    valid =
      Enum.filter(command.message_id, fn id ->
        match?({:ok, _}, Pulsar.Broker.encode_command(%{command | message_id: [id]}))
      end)

    if valid != [] and valid != command.message_id, do: send_ack(state, valid, nil)
  end

  defp process_single_message(%Pulsar.Message{} = message, {:continue, state, nacked_ids}) do
    result = Dispatch.message(state, message)
    message_ids_list = List.wrap(message.message_id)

    case result do
      {:ok, new_callback_state} ->
        state =
          if Pulsar.Message.valid?(message) and is_struct(message.message_id, Binary.MessageIdData) do
            ack_message_ids(state, message_ids_list, :group)
          else
            ack_message_ids(state, message_ids_list, :immediate, Decoder.wire_validation_error(message))
          end

        {:cont, {:continue, %{state | callback_state: new_callback_state}, nacked_ids}}

      {:noreply, new_callback_state} ->
        {:cont, {:continue, %{state | callback_state: new_callback_state}, nacked_ids}}

      {:error, reason, new_callback_state} ->
        redelivery_count = Pulsar.Message.redelivery_count(message)

        Logger.warning(
          "Message processing failed: #{inspect(reason)}, tracking for redelivery (count: #{redelivery_count})"
        )

        {:cont, {:continue, %{state | callback_state: new_callback_state}, message_ids_list ++ nacked_ids}}

      {:stop, reason, new_callback_state} ->
        # Do not force an entry-level ack for a partial batch: that would also acknowledge the
        # unread suffix. The normal ledger sends the prefix only when batch-index acks are enabled.
        state = ack_message_ids(flush_acks(state), message_ids_list, :immediate, Decoder.wire_validation_error(message))
        {:halt, {{:stop, reason}, %{state | callback_state: new_callback_state}, nacked_ids}}
    end
  end

  defp callback_result({:reply, reply, state, timeout}) when is_integer(timeout),
    do: {:reply, reply, remember_timeout(state, timeout), timeout}

  defp callback_result({:noreply, state, timeout}) when is_integer(timeout),
    do: {:noreply, remember_timeout(state, timeout), timeout}

  defp callback_result(result), do: result

  defp remember_timeout(%{ack_group: nil} = state, _timeout), do: state

  defp remember_timeout(state, timeout) do
    %{state | idle_deadline: System.monotonic_time(:millisecond) + timeout}
  end

  # A subscribe that timed out may still complete. The broker then names the active consumer before
  # the worker has subscribed again, and does not name it again once the worker has.
  defp notify_activity(%__MODULE__{ready: false} = state, activity),
    do: {:noreply, %{state | withheld_activity: activity}}

  defp notify_activity(state, activity), do: callback_result(Dispatch.notify(state, activity))

  @impl true
  def terminate(reason, state) do
    if reason in [:normal, :shutdown] or match?({:shutdown, _}, reason), do: flush_acks(state)
    Dispatch.terminate(reason, state)
    :ok
  end

  @impl true
  def handle_call(request, from, %{idle_deadline: deadline} = state) when is_integer(deadline),
    do: handle_call(request, from, %{state | idle_deadline: nil})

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
    {:reply, :ok, ack_message_ids(state, message_ids, :group)}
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
  def handle_cast(request, state), do: callback_result(Dispatch.handle_cast(request, %{state | idle_deadline: nil}))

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
    seek_command =
      %Binary.CommandSeek{consumer_id: consumer_id}
      |> maybe_add_message_id(message_id)
      |> maybe_add_timestamp(timestamp)

    Pulsar.Broker.send_request(broker_pid, seek_command)
  end

  defp maybe_add_message_id(command, nil), do: command

  defp maybe_add_message_id(command, {ledger_id, entry_id}) do
    %{command | message_id: %Binary.MessageIdData{ledgerId: ledger_id, entryId: entry_id}}
  end

  defp maybe_add_timestamp(command, nil), do: command

  defp maybe_add_timestamp(command, timestamp) do
    %{command | message_publish_time: timestamp}
  end

  defp schedule_redelivery(nil), do: :ok

  defp schedule_redelivery(interval) when is_integer(interval) and interval > 0 do
    Process.send_after(self(), :trigger_redelivery, interval)
    :ok
  end

  defp schedule_chunk_cleanup(interval) when interval in [false, nil], do: :ok

  defp schedule_chunk_cleanup(interval) when is_integer(interval) and interval > 0 do
    Process.send_after(self(), :cleanup_expired_chunks, interval)
    :ok
  end
end
