defmodule Pulsar.Consumer.Worker do
  @moduledoc false

  # The GenServer behind a single consumer. Pulsar.Consumer starts one for the
  # topic or for each partition, each under a supervisor of its own.

  use GenServer

  alias Pulsar.Backoff
  alias Pulsar.Consumer.Ack
  alias Pulsar.Consumer.ChunkedMessageContext
  alias Pulsar.Consumer.DeadLetter
  alias Pulsar.Consumer.Decoder
  alias Pulsar.Consumer.Flow
  alias Pulsar.Protocol
  alias Pulsar.Protocol.Binary.Pulsar.Proto, as: Binary
  alias Pulsar.Schema
  alias Pulsar.Topology.Resolver

  require Logger

  defstruct [
    :client,
    :topic,
    :base_topic,
    :partition,
    :segment,
    :stream_gate,
    :stream_handoff,
    :bucket_ranges,
    {:stream_pending, %{}},
    {:stream_sequence, 0},
    {:stream_receipts, %{}},
    {:draining?, false},
    :connection_slot,
    :subscription_name,
    :subscription_type,
    :consumer_id,
    :consumer_name,
    :callback_module,
    :callback_state,
    :broker_pid,
    :broker_monitor,
    {:ready, false},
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
    :acks,
    :redelivery_interval,
    :max_redelivery,
    :dead_letter_root,
    :dead_letter_topic,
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
          stream_gate: :atomics.atomics_ref() | nil,
          stream_handoff: :atomics.atomics_ref() | nil,
          bucket_ranges: [Binary.IntRange.t()] | nil,
          stream_pending: %{Ack.cursor_position() => {non_neg_integer(), Binary.MessageIdData.t()}},
          stream_sequence: non_neg_integer(),
          stream_receipts: %{reference() => true},
          draining?: boolean(),
          connection_slot: non_neg_integer(),
          subscription_name: String.t(),
          subscription_type: atom(),
          consumer_id: integer(),
          consumer_name: String.t() | nil,
          callback_module: module(),
          callback_state: term(),
          broker_pid: pid(),
          broker_monitor: reference(),
          ready: boolean(),
          flow_policy: :auto | flow_mfa(),
          flow_initial: non_neg_integer(),
          flow_threshold: non_neg_integer(),
          flow_refill: non_neg_integer(),
          flow_outstanding_permits: non_neg_integer(),
          initial_position: atom(),
          force_create_topic: boolean(),
          start_message_id: {non_neg_integer(), non_neg_integer()},
          start_timestamp: non_neg_integer(),
          acks: Ack.t(),
          redelivery_interval: non_neg_integer() | nil,
          max_redelivery: non_neg_integer() | nil,
          dead_letter_root: pid() | nil,
          dead_letter_topic: String.t() | nil,
          chunked_message_contexts: %{optional(String.t()) => ChunkedMessageContext.t()},
          max_pending_chunked_messages: non_neg_integer(),
          expire_incomplete_chunked_message_after: non_neg_integer(),
          schema: Schema.t() | nil,
          schema_version: binary() | nil
        }

  ## Public API

  @doc false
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

  @doc false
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
  def send_flow(consumer, permits) when is_integer(permits) and permits > 0 do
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

  @doc false
  @spec drain(pid()) :: :ok
  def drain(consumer), do: GenServer.cast(consumer, :drain_stream_segment)

  ## GenServer Callbacks

  @impl true
  def init(opts) do
    # A worker is taken out of the tree by its parent rather than by exiting, and an untrapped
    # child is killed outright by that - skipping terminate/2, and with it the callback's.
    Process.flag(:trap_exit, true)

    # Option names and struct field names are the same, so struct/2 carries them across
    # and ignores the topology options that are not part of a consumer's state. That
    # includes :dead_letter_root, resolved once for the whole consumer by Pulsar.Topology.
    state = %{
      struct(__MODULE__, opts)
      | consumer_id: System.unique_integer([:positive, :monotonic]),
        consumer_name: Keyword.get(opts, :name),
        acks: Ack.new(Keyword.take(opts, [:batch_index_ack_enabled, :ack_type])),
        schema: build_schema(Keyword.get(opts, :schema)),
        max_redelivery: max_redelivery(Keyword.get(opts, :dead_letter_policy))
    }

    Logger.debug("Starting consumer for topic #{state.topic}")

    startup_delay_ms = Keyword.fetch!(opts, :startup_delay_ms)
    startup_jitter_ms = Keyword.fetch!(opts, :startup_jitter_ms)

    init_args = Keyword.fetch!(opts, :init_args)

    if startup_delay_ms + startup_jitter_ms > 0 do
      {:ok, state, {:continue, {:startup_delay, startup_delay_ms, startup_jitter_ms, init_args}}}
    else
      {:ok, state, {:continue, {:subscribe, init_args}}}
    end
  end

  # By timer rather than by sleeping: a worker that traps exits is only shut down while it is
  # reading its mailbox, and one asleep in a callback is killed after the shutdown timeout -
  # skipping the terminate/2 that trapping exists to guarantee.
  @impl true
  def handle_continue({:startup_delay, base_delay_ms, jitter_ms, init_args}, state) do
    jitter = if jitter_ms > 0, do: :rand.uniform(jitter_ms), else: 0
    total_delay_ms = base_delay_ms + jitter
    Logger.debug("Consumer waiting #{total_delay_ms}ms (base: #{base_delay_ms}ms, jitter: #{jitter}ms)")
    Process.send_after(self(), {:subscribe_now, init_args}, total_delay_ms)

    {:noreply, state}
  end

  def handle_continue({:subscribe, init_args}, state) do
    attempt_subscribe(state, init_args, 0, Backoff.deadline())
  end

  def handle_continue(:finish_drain, state) do
    close = %Binary.CommandCloseConsumer{consumer_id: state.consumer_id}

    case Pulsar.Broker.send_request(state.broker_pid, close) do
      {:ok, _response} ->
        Pulsar.Broker.forget_consumer(state.broker_pid, state.consumer_id)
        finish_release(state)

      {:error, reason} ->
        {:stop, {:segment_close_failed, reason}, state}
    end
  end

  def handle_continue({:seek_subscription, init_args}, state) do
    case maybe_seek_subscription(
           state.broker_pid,
           state.consumer_id,
           state.start_message_id,
           state.start_timestamp
         ) do
      {:ok, :skipped} ->
        {:noreply, state, {:continue, {:send_initial_flow, init_args}}}

      {:ok, _response} ->
        {:noreply, state, {:continue, {:resubscribe, init_args}}}

      {:error, {:UnknownError, "Reset subscription to publish time error: Failed to fence subscription"}} ->
        {:noreply, state, {:continue, {:resubscribe, init_args}}}

      {:error, reason} ->
        {:stop, reason, state}
    end
  end

  def handle_continue({:resubscribe, init_args}, state) do
    receive do
      # When sending a Seek, we expect the broker to send a CloseConsumer
      {:broker_message, %Binary.CommandCloseConsumer{}} ->
        case subscribe_to_topic(
               state.broker_pid,
               state.topic,
               state.subscription_name,
               state.subscription_type,
               state.consumer_id,
               state.consumer_name,
               initial_position: state.initial_position,
               durable: state.durable,
               force_create_topic: state.force_create_topic,
               read_compacted: state.read_compacted,
               schema: state.schema,
               bucket_ranges: state.bucket_ranges
             ) do
          {:ok, _response} ->
            {:noreply, state, {:continue, {:send_initial_flow, init_args}}}

          {:error, reason} ->
            {:stop, reason, state}
        end
    after
      # TO-DO: Should be configurable
      1_000 ->
        {:stop, :no_close_consumer, state}
    end
  end

  def handle_continue({:send_initial_flow, init_args}, state) do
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
         }, {:continue, {:init_callback, init_args}}}

      {:error, reason} ->
        {:stop, reason, state}
    end
  end

  def handle_continue({:init_callback, init_args}, state) do
    case state.callback_module.init(init_args, context(state)) do
      {:ok, callback_state} ->
        {:noreply, %{state | callback_state: callback_state, ready: true}}

      {:error, reason} ->
        {:stop, reason, state}
    end
  end

  defp context(state) do
    %{
      topic: state.topic,
      base_topic: state.base_topic,
      partition: state.partition,
      segment: state.segment,
      subscription_name: state.subscription_name,
      subscription_type: state.subscription_type,
      consumer_name: state.consumer_name
    }
  end

  defp subscribe(state) do
    with {:ok, broker_pid} <-
           Resolver.lookup_topic(state.topic,
             client: state.client,
             connection_slot: state.connection_slot
           ),
         :ok <- Pulsar.Broker.register_consumer(broker_pid, state.consumer_id, self()),
         {:ok, _response} <-
           subscribe_to_topic(
             broker_pid,
             state.topic,
             state.subscription_name,
             state.subscription_type,
             state.consumer_id,
             state.consumer_name,
             initial_position: state.initial_position,
             durable: state.durable,
             force_create_topic: state.force_create_topic,
             read_compacted: state.read_compacted,
             schema: state.schema,
             bucket_ranges: state.bucket_ranges
           ) do
      {:ok, broker_pid}
    end
  end

  @impl true
  def handle_info({:broker_message, %Binary.CommandCloseConsumer{}}, state) do
    {:stop, :broker_close_requested, state}
  end

  def handle_info({:broker_message, %Binary.CommandActiveConsumerChange{is_active: true}}, state) do
    Logger.info("Consumer #{state.consumer_id} became the active consumer for subscription #{state.subscription_name}")

    dispatch_event(state, :became_active)
  end

  def handle_info({:broker_message, %Binary.CommandActiveConsumerChange{is_active: false}}, state) do
    Logger.info("Consumer #{state.consumer_id} became a passive consumer for subscription #{state.subscription_name}")

    dispatch_event(state, :became_passive)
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

    dispatch_event(state, :reached_end_of_topic)
  end

  def handle_info({:broker_message, message_data}, state) do
    {messages, skipped_ids, permits_consumed, chunks} =
      Decoder.decode(
        message_data,
        state.chunked_message_contexts,
        state.max_pending_chunked_messages,
        fn -> consumer_metadata(state) end
      )

    # Individual acknowledgement counts skipped messages off so the local batch tally can
    # complete. A cumulative acknowledgement follows Java's more conservative rule: filtering
    # a message from delivery does not itself move the subscription cursor. A later visible ack
    # can still pass and therefore cover it.
    new_state =
      %{state | chunked_message_contexts: chunks}
      |> Flow.consume(permits_consumed)
      |> record_skipped_ids(skipped_ids)

    # A delivery the policy is done with is diverted instead of delivered, not as well as.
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

  @impl true
  def handle_info(:trigger_redelivery, state) do
    new_state =
      case Ack.take_nacked(state.acks) do
        {[], _acks} ->
          state

        {entry_ids, acks} ->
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
        fn -> consumer_metadata(state) end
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
  def handle_info({:subscribe_now, init_args}, state) do
    {:noreply, state, {:continue, {:subscribe, init_args}}}
  end

  def handle_info({:retry_subscribe, init_args, backoff, deadline}, state) do
    attempt_subscribe(state, init_args, backoff, deadline)
  end

  # Trapping exits solely to run terminate/2 must preserve the exit reason an untrapped process
  # would receive. In particular, transient children must remain stopped after a linked shutdown.
  def handle_info({:EXIT, _pid, :normal}, state), do: {:noreply, state}

  def handle_info({:EXIT, pid, reason}, state) do
    Logger.info("#{inspect(pid)} exited: #{inspect(reason)}, consumer stopping")

    {:stop, reason, state}
  end

  # Nothing is handed to a callback before its init/2 has run, and the startup delay and the
  # gaps between subscribe retries both leave the worker reading its mailbox.
  def handle_info(_message, %__MODULE__{ready: false} = state), do: {:noreply, state}

  @impl true
  def handle_info(message, state) do
    case state.callback_module.handle_info(message, state.callback_state) do
      {:noreply, new_callback_state} ->
        {:noreply, %{state | callback_state: new_callback_state}}

      {:noreply, new_callback_state, timeout_or_hibernate} ->
        {:noreply, %{state | callback_state: new_callback_state}, timeout_or_hibernate}

      {:stop, reason, new_callback_state} ->
        {:stop, reason, %{state | callback_state: new_callback_state}}
    end
  end

  defp handle_delivery(message_data, state) do
    {messages, skipped_ids, new_state, permits_consumed} =
      case message_data do
        {:invalid, command, bytes, validation_error} ->
          report_invalid_message(state, validation_error)
          message = build_invalid_message(command, bytes, validation_error)
          {[message], [], state, Pulsar.Message.num_broker_messages(message)}

        {command, metadata, payload, broker_metadata} ->
          if chunked_message?(metadata) do
            # A chunk is a slice of the compressed message, so it cannot be decompressed
            # before the rest of the slices are back around it.
            {state_after, msgs} = maybe_assemble_chunked_message(state, command, metadata, payload, broker_metadata)
            # Each chunk is one broker delivery, whether or not it completes the message.
            {msgs, [], state_after, 1}
          else
            {msgs, skipped_ids} = build_messages_from_entry(command, metadata, payload, broker_metadata, state)
            # A skipped message was still sent, and still charged a permit.
            permits = length(skipped_ids) + Enum.sum(Enum.map(msgs, &Pulsar.Message.num_broker_messages/1))
            {msgs, skipped_ids, state, permits}
          end

        {commands, metadatas, payload, broker_metadatas, %{error: detail} = chunk_metadata} ->
          report_invalid_message(
            state,
            :incomplete_chunked_message,
            detail
          )

          chunk_metadata_full =
            Map.merge(chunk_metadata, %{
              commands: commands,
              metadatas: metadatas,
              broker_metadatas: broker_metadatas
            })

          message = build_message_from_chunk(chunk_metadata_full, payload, :incomplete_chunked_message)
          # The received chunks spent their permits on arrival; this delivery is synthetic.
          {[message], [], state, 0}
      end

    # Individual acknowledgement counts skipped messages off so the local batch tally can
    # complete. A cumulative acknowledgement follows Java's more conservative rule: filtering
    # a message from delivery does not itself move the subscription cursor. A later visible ack
    # can still pass and therefore cover it.
    new_state =
      new_state
      |> decrement_permits(permits_consumed)
      |> record_skipped_ids(skipped_ids)

    # A delivery the policy is done with is diverted instead of delivered, not as well as.
    result =
      case divert(new_state, messages) do
        {:divert, redelivery_count} -> {:continue, send_batch_to_dead_letter(new_state, messages, redelivery_count)}
        :deliver -> process_messages_normally(new_state, messages)
      end

    case result do
      {:continue, new_state} -> {:noreply, apply_flow_policy(new_state, permits_consumed)}
      {:stop, reason, new_state} -> {:stop, reason, new_state}
    end
  end

  defp dispatch_event(%__MODULE__{ready: false} = state, _callback_fun), do: {:noreply, state}

  defp dispatch_event(state, callback_fun) do
    case apply(state.callback_module, callback_fun, [state.callback_state]) do
      {:ok, callback_state} ->
        {:noreply, %{state | callback_state: callback_state}}

      # Kept for callback compatibility: these notifications used the GenServer-style result
      # before {:ok, state} made their notification-only role explicit.
      {:noreply, callback_state} ->
        {:noreply, %{state | callback_state: callback_state}}

      {:noreply, callback_state, timeout_or_hibernate} ->
        {:noreply, %{state | callback_state: callback_state}, timeout_or_hibernate}

      {:stop, reason, callback_state} ->
        {:stop, reason, %{state | callback_state: callback_state}}
    end
  end

  # Answered before counting, so a consumer with no dead letter policy never walks a delivery.
  defp divert(%__MODULE__{max_redelivery: nil}, _messages), do: :deliver
  defp divert(%__MODULE__{dead_letter_root: nil}, _messages), do: :deliver

  defp divert(%__MODULE__{} = state, messages) do
    redelivery_count = batch_redelivery_count(messages)

    if redelivery_count >= state.max_redelivery, do: {:divert, redelivery_count}, else: :deliver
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
        "#{state.max_redelivery}, diverting to the dead letter topic"
    )

    {:ok, producer} = DeadLetter.producer(state.dead_letter_root)

    state =
      Enum.reduce(messages, state, fn %Pulsar.Message{} = message, acc_state ->
        :ok = DeadLetter.divert(producer, message, acc_state.topic)
        ack_message_ids(acc_state, List.wrap(message.message_id), Decoder.wire_validation_error(message))
      end)

    :telemetry.execute(
      [:pulsar, :consumer, :dead_letter, :diverted],
      %{count: length(messages)},
      dead_letter_metadata(state, redelivery_count)
    )

    state
  end

  defp dead_letter_metadata(state, redelivery_count) do
    state
    |> consumer_metadata()
    |> Map.merge(%{dead_letter_topic: state.dead_letter_topic, redelivery_count: redelivery_count})
  end

  # Shared by every event this consumer emits, so they all group the same way.
  defp consumer_metadata(state) do
    %{
      topic: state.topic,
      base_topic: state.base_topic,
      partition: state.partition,
      segment: state.segment,
      subscription_name: state.subscription_name,
      consumer_id: state.consumer_id
    }
  end

  defp process_messages_normally(state, messages) when is_list(messages) do
    result = Enum.reduce_while(messages, {:continue, state, []}, &dispatch_message/2)

    {outcome, new_state, nacked_ids} =
      case result do
        {:continue, new_state, nacked_ids} -> {:continue, new_state, nacked_ids}
        {:stop, reason, new_state, nacked_ids} -> {{:stop, reason}, new_state, nacked_ids}
      end

    report_nacked(state, nacked_ids)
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

    :ok = Pulsar.Broker.send_command(state.broker_pid, redeliver_command)
    Logger.warning("Requested redelivery of #{length(entry_ids)} NACKed messages")

    :telemetry.execute(
      [:pulsar, :consumer, :redelivery, :requested],
      %{count: length(entry_ids)},
      consumer_metadata(state)
    )
  end

  defp dispatch_message(message, {:continue, state, nacked_ids} = acc) do
    if stream_revoked?(state) do
      {:halt, acc}
    else
      case process_single_message(state, message, nacked_ids) do
        {:continue, _state, _nacked_ids} = result -> {:cont, result}
        {:stop, _reason, _state, _nacked_ids} = result -> {:halt, result}
      end
    end
  end

  defp report_nacked(_state, []), do: :ok

  defp report_nacked(state, ids) do
    :telemetry.execute(
      [:pulsar, :consumer, :message, :nacked],
      %{count: length(ids)},
      consumer_metadata(state)
    )
  end

  defp track_nacked(state, []), do: state

  # Nothing fires :trigger_redelivery without an interval, so the entry is not coming back and
  # its tally is deliberately kept: acking the message later still completes it.
  defp track_nacked(%__MODULE__{redelivery_interval: nil} = state, nacked_ids) do
    Logger.debug("NACKed #{length(nacked_ids)} message(s), but no redelivery_interval configured")
    state
  end

  defp track_nacked(%__MODULE__{} = state, nacked_ids) do
    %{state | acks: Ack.record_nack(state.acks, nacked_ids)}
  end

  defp record_skipped_ids(%__MODULE__{acks: %Ack{ack_type: :cumulative}} = state, _skipped_ids), do: state
  defp record_skipped_ids(%__MODULE__{} = state, skipped_ids), do: ack_message_ids(state, skipped_ids)

  defp ack_message_ids(state, message_ids, validation_error \\ nil) do
    {to_send, acks} = Ack.record_ack(state.acks, message_ids)

    case to_send do
      [] -> %{state | acks: acks}
      ids -> send_ack(%{state | acks: acks}, ids, validation_error)
    end
  end

  defp track_stream_delivery(%{stream_gate: nil} = state, _ids), do: state

  defp track_stream_delivery(state, ids) do
    {pending, sequence} =
      Enum.reduce(ids, {state.stream_pending, state.stream_sequence}, fn id, {pending, sequence} ->
        {Map.put_new(pending, Ack.cursor_position(id), {sequence, id}), sequence + 1}
      end)

    %{state | stream_pending: pending, stream_sequence: sequence}
  end

  defp acknowledge_delivery(%{stream_gate: nil} = state, ids, validation_error) do
    ack_message_ids(state, ids, validation_error)
  end

  defp acknowledge_delivery(state, [], _validation_error), do: state

  defp acknowledge_delivery(%{acks: %{ack_type: :cumulative}} = state, ids, validation_error) do
    state = ack_message_ids(state, ids, validation_error)
    # A partial batch may need to replay if batch-index acks are disabled. The app has
    # acknowledged its deliveries either way, and the broker retains any unsent suffix.
    last = ids |> Enum.map(&Ack.cursor_position/1) |> Enum.max()
    pending = Map.reject(state.stream_pending, fn {position, _delivery} -> position <= last end)
    %{state | stream_pending: pending}
  end

  defp acknowledge_delivery(state, ids, validation_error) do
    # A bucket-shared subscription forbids cumulative acks on the wire. Only the messages
    # received by this worker are eligible for the cumulative callback acknowledgement.
    # Different buckets can be replayed out of ledger order. Cumulative ack follows the
    # order in which this worker delivered the messages to the callback.
    last =
      Enum.reduce(ids, -1, fn id, last ->
        case Map.get(state.stream_pending, Ack.cursor_position(id)) do
          {sequence, _id} -> max(last, sequence)
          nil -> last
        end
      end)

    {acknowledged, pending} =
      Map.split_with(state.stream_pending, fn {_position, {sequence, _id}} -> sequence <= last end)

    ids = for {_position, {_sequence, id}} <- acknowledged, do: id
    ack_message_ids(%{state | stream_pending: pending}, ids, validation_error)
  end

  defp send_ack(state, message_ids, validation_error) do
    ack_command = %Binary.CommandAck{
      consumer_id: state.consumer_id,
      ack_type: Protocol.to_ack_type(state.acks.ack_type),
      message_id: message_ids,
      validation_error: validation_error
    }

    if is_nil(state.stream_gate) do
      :ok = Pulsar.Broker.send_command(state.broker_pid, ack_command)
      state
    else
      ref = Pulsar.Broker.send_ack_with_receipt(state.broker_pid, ack_command)
      %{state | stream_receipts: Map.put(state.stream_receipts, ref, true)}
    end
  end

  defp process_single_message(state, %Pulsar.Message{} = message, nacked_acc) do
    # Every unusable delivery, including an incomplete chunked message, goes to its own
    # callback so handle_message/2 can trust what it is given.
    result =
      if Pulsar.Message.valid?(message) do
        state.callback_module.handle_message(message, state.callback_state)
      else
        state.callback_module.handle_invalid_message(message, state.callback_state)
      end

    message_ids_list = List.wrap(message.message_id)
    state = track_stream_delivery(state, message_ids_list)

    case result do
      {:ok, new_callback_state} ->
        state = ack_message_ids(state, message_ids_list, Decoder.wire_validation_error(message))
        {:continue, %{state | callback_state: new_callback_state}, nacked_acc}

      {:noreply, new_callback_state} ->
        {:continue, %{state | callback_state: new_callback_state}, nacked_acc}

      {:error, reason, new_callback_state} when not is_nil(state.stream_gate) ->
        # A later cumulative ack would cover this delivery. Let the broker replay it
        # when the subscription reattaches, and leave the rest of this batch unread.
        report_nacked(state, message_ids_list)
        {:stop, {:stream_delivery_failed, reason}, %{state | callback_state: new_callback_state}, nacked_acc}

      {:error, reason, new_callback_state} ->
        redelivery_count = Pulsar.Message.redelivery_count(message)

        Logger.warning(
          "Message processing failed: #{inspect(reason)}, tracking for redelivery (count: #{redelivery_count})"
        )

        {:continue, %{state | callback_state: new_callback_state}, message_ids_list ++ nacked_acc}

      {:stop, reason, new_callback_state} ->
        # Do not force an entry-level ack for a partial batch: that would also acknowledge the
        # unread suffix. The normal ledger sends the prefix only when batch-index acks are enabled.
        state = ack_message_ids(state, message_ids_list, Decoder.wire_validation_error(message))
        {:stop, reason, %{state | callback_state: new_callback_state}, nacked_acc}
    end
  end

  @impl true
  def terminate(_reason, %__MODULE__{ready: false}), do: :ok

  def terminate(reason, state) do
    try do
      state.callback_module.terminate(reason, state.callback_state)
    rescue
      error ->
        Logger.warning("Error in callback terminate function: #{inspect(error)}")
    end

    :ok
  end

  @impl true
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
    state = acknowledge_delivery(state, message_ids, nil)
    if state.draining?, do: {:reply, :ok, state, drain_continue(state)}, else: {:reply, :ok, state}
  end

  def handle_call({:nack, message_ids}, _from, %{stream_gate: gate} = state)
      when is_list(message_ids) and not is_nil(gate) do
    case Enum.filter(message_ids, &Map.has_key?(state.stream_pending, Ack.cursor_position(&1))) do
      [] ->
        {:reply, :ok, state}

      pending ->
        report_nacked(state, pending)
        {:stop, {:stream_delivery_failed, :nack}, :ok, state}
    end
  end

  def handle_call({:nack, message_ids}, _from, state) when is_list(message_ids) do
    # Manual NACK follows the same pattern as auto-NACK:
    # - Add to nacked_messages if redelivery_interval is configured (for periodic redelivery)
    # - Note: DLQ logic cannot be applied here since we don't have redelivery_count or payload
    #   from the broker. The DLQ will only trigger on subsequent redeliveries when the message
    #   comes back through handle_message with an updated redelivery_count.

    report_nacked(state, message_ids)
    {:reply, :ok, track_nacked(state, message_ids)}
  end

  def handle_call(_request, _from, %__MODULE__{ready: false} = state) do
    {:reply, {:error, :not_ready}, state}
  end

  def handle_call(request, from, state) do
    case state.callback_module.handle_call(request, from, state.callback_state) do
      {:reply, reply, new_callback_state} ->
        {:reply, reply, %{state | callback_state: new_callback_state}}

      {:reply, reply, new_callback_state, timeout_or_hibernate} ->
        {:reply, reply, %{state | callback_state: new_callback_state}, timeout_or_hibernate}

      {:noreply, new_callback_state} ->
        {:noreply, %{state | callback_state: new_callback_state}}

      {:noreply, new_callback_state, timeout_or_hibernate} ->
        {:noreply, %{state | callback_state: new_callback_state}, timeout_or_hibernate}

      {:stop, reason, reply, new_callback_state} ->
        {:stop, reason, reply, %{state | callback_state: new_callback_state}}

      {:stop, reason, new_callback_state} ->
        {:stop, reason, %{state | callback_state: new_callback_state}}
    end
  end

  @impl true
  def handle_cast(:drain_stream_segment, %{stream_gate: gate, broker_pid: nil} = state) when not is_nil(gate) do
    finish_release(state)
  end

  def handle_cast(:drain_stream_segment, %{stream_gate: gate} = state) when not is_nil(gate) do
    if !state.draining? do
      :telemetry.execute(
        [:pulsar, :consumer, :segment, :draining],
        %{pending: map_size(state.stream_pending)},
        Map.put(consumer_metadata(state), :worker, self())
      )
    end

    state = %{state | draining?: true}
    {:noreply, state, drain_continue(state)}
  end

  def handle_cast(_request, %__MODULE__{ready: false} = state), do: {:noreply, state}

  def handle_cast(request, state) do
    case state.callback_module.handle_cast(request, state.callback_state) do
      {:noreply, new_callback_state} ->
        {:noreply, %{state | callback_state: new_callback_state}}

      {:noreply, new_callback_state, timeout_or_hibernate} ->
        {:noreply, %{state | callback_state: new_callback_state}, timeout_or_hibernate}

      {:stop, reason, new_callback_state} ->
        {:stop, reason, %{state | callback_state: new_callback_state}}
    end
  end

  ## Private Functions

  defp stream_revoked?(%{stream_gate: nil}), do: false
  defp stream_revoked?(%{stream_gate: gate}), do: :atomics.get(gate, 1) != 0

  defp finish_release(state) do
    # Distinguish an orderly release from deliberate callback completion.
    :atomics.put(state.stream_gate, 1, 2)
    {:stop, :normal, state}
  end

  defp drain_continue(%{draining?: true, stream_pending: pending, stream_receipts: receipts})
       when map_size(pending) == 0 and map_size(receipts) == 0 do
    {:continue, :finish_drain}
  end

  defp drain_continue(_state), do: :infinity

  defp segment_gone(state) do
    Logger.info("Segment #{state.segment} of #{state.base_topic} no longer exists; its consumer stops")
    {:stop, :normal, state}
  end

  defp attempt_subscribe(state, init_args, backoff, deadline) do
    if stream_revoked?(state) do
      finish_release(state)
    else
      do_attempt_subscribe(state, init_args, backoff, deadline)
    end
  end

  defp do_attempt_subscribe(state, init_args, backoff, deadline) do
    case subscribe(state) do
      {:ok, broker_pid} ->
        if state.stream_handoff, do: :atomics.put(state.stream_handoff, @handoff_attached_slot, 1)
        {:noreply, %{state | broker_pid: broker_pid}, {:continue, {:seek_subscription, init_args}}}

      # The broker deletes a sealed segment's topic once it is garbage collected, which can reach
      # the worker before the layout that drops the segment reaches its controller. The segment is
      # finished rather than failed, so the worker stops normally and stays stopped until then.
      {:error, {:lookup_failed, :TopicNotFound}} when is_integer(state.segment) ->
        segment_gone(state)

      {:error, {:TopicNotFound, _message}} when is_integer(state.segment) ->
        segment_gone(state)

      {:error, reason} ->
        case subscribe_retry(state, reason, backoff, deadline) do
          {:retry, wait, next} ->
            Process.send_after(self(), {:retry_subscribe, init_args, next, deadline}, wait)
            {:noreply, state}

          :give_up ->
            Logger.error("Consumer for #{state.topic} cannot subscribe: #{inspect(reason)}")
            {:stop, reason, state}
        end
    end
  end

  # An old stream owner can still hold the Exclusive slot or the previous dispatch mode
  # while it drains. A live Shared or Failover subscription is a different consumer model.
  defp subscribe_retry(%{stream_gate: gate} = state, {:ConsumerBusy, message} = reason, backoff, deadline)
       when not is_nil(gate) do
    if stream_handoff_busy?(message) do
      retry = Backoff.retry_in(backoff, handoff_deadline(state.stream_handoff))

      case retry do
        {:retry, _wait, next}
        when backoff < @stream_handoff_warning_backoff and next >= @stream_handoff_warning_backoff ->
          Logger.warning(
            "Waiting to attach #{state.topic} to subscription #{state.subscription_name}: #{inspect(reason)}"
          )

        _ ->
          :ok
      end

      retry
    else
      Backoff.retry_in(reason, backoff, deadline)
    end
  end

  defp subscribe_retry(_state, reason, backoff, deadline), do: Backoff.retry_in(reason, backoff, deadline)

  # A later assignment may be waiting for an application to acknowledge a revoked delivery.
  defp handoff_deadline(nil), do: :infinity

  # The first assignment keeps its deadline across worker and segment supervisor restarts.
  defp handoff_deadline(handoff) do
    case {:atomics.get(handoff, @handoff_attached_slot), :atomics.get(handoff, @handoff_deadline_slot)} do
      {1, _deadline} ->
        :infinity

      {0, 0} ->
        deadline = Backoff.deadline(@stream_handoff_retry_budget)
        :ok = :atomics.put(handoff, @handoff_deadline_slot, deadline)
        deadline

      {0, deadline} ->
        deadline
    end
  end

  defp stream_handoff_busy?("Exclusive consumer is already connected" <> _), do: true
  defp stream_handoff_busy?("Subscription is of different type. Active subscription type of 'Exclusive'" <> _), do: true
  defp stream_handoff_busy?("Subscription is of different type. Active subscription type of 'Key_Shared'" <> _), do: true
  defp stream_handoff_busy?(_message), do: false

  defp initial_position(:latest), do: :Latest
  defp initial_position(:earliest), do: :Earliest

  defp subscribe_to_topic(broker_pid, topic, subscription_name, subscription_type, consumer_id, consumer_name, opts) do
    request_id = System.unique_integer([:positive, :monotonic])
    initial_position = opts |> Keyword.get(:initial_position) |> initial_position()
    durable = Keyword.get(opts, :durable, true)
    force_create_topic = Keyword.get(opts, :force_create_topic, true)
    read_compacted = Keyword.get(opts, :read_compacted, false)
    schema = Keyword.get(opts, :schema)

    subscribe_command =
      %Binary.CommandSubscribe{
        topic: topic,
        subscription: subscription_name,
        subType: Protocol.to_subscription_type(subscription_type),
        consumer_id: consumer_id,
        consumer_name: consumer_name,
        request_id: request_id,
        initialPosition: initial_position,
        durable: durable,
        force_topic_creation: force_create_topic,
        read_compacted: read_compacted,
        schema: Schema.to_binary(schema),
        keySharedMeta: bucket_dispatch(Keyword.get(opts, :bucket_ranges)),
        metadata: stream_metadata(topic, Keyword.get(opts, :bucket_ranges))
      }

    Pulsar.Broker.send_request(broker_pid, subscribe_command)
  end

  defp bucket_dispatch(ranges) when ranges in [nil, []], do: nil

  defp bucket_dispatch(ranges) do
    %Binary.KeySharedMeta{keySharedMode: :STICKY, hashRanges: ranges, entryBucketDispatch: true}
  end

  defp stream_metadata("persistent://" <> _, ranges) when is_list(ranges) do
    [%Binary.KeyValue{key: "__pulsar.v5.managed", value: "true"}]
  end

  defp stream_metadata(_topic, _ranges), do: []

  defp maybe_seek_subscription(_broker_pid, _consumer_id, nil, nil) do
    {:ok, :skipped}
  end

  defp maybe_seek_subscription(broker_pid, consumer_id, message_id, timestamp) do
    request_id = System.unique_integer([:positive, :monotonic])

    seek_command =
      %Binary.CommandSeek{
        consumer_id: consumer_id,
        request_id: request_id
      }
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

  # Pulsar.Consumer.Options requires a positive integer here, so a policy always carries one.
  defp max_redelivery(nil), do: nil
  defp max_redelivery(policy) when is_list(policy), do: Keyword.fetch!(policy, :max_redelivery)

  defp schedule_chunk_cleanup(interval) when interval in [false, nil], do: :ok

  defp schedule_chunk_cleanup(interval) when is_integer(interval) and interval > 0 do
    Process.send_after(self(), :cleanup_expired_chunks, interval)
    :ok
  end

  # Schema helpers

  defp build_schema(nil), do: nil

  defp build_schema(opts) when is_list(opts) do
    case Schema.new(opts) do
      {:ok, schema} -> schema
      {:error, reason} -> raise ArgumentError, "invalid schema: #{inspect(reason)}"
    end
  end
end
