defmodule Pulsar.StreamConsumer.Worker do
  @moduledoc false

  # The process behind one segment assigned to a Pulsar.StreamConsumer. A Pulsar.Consumer.Worker
  # owns its partition or segment for as long as it exists. A stream worker holds its segment
  # only while the broker assigns it, and hands it over when the assignment moves:
  #
  #     waiting --assigned--> active --revoked--> draining --> released
  #        \-------------revoked-------------------------------^
  #
  # Its controller sends {:segment_assignment, :assigned | :revoked, controller} whenever it
  # applies an assignment, and the worker owns the transitions:
  #
  # - A waiting worker has no subscription. One its supervisor restarts attaches only once
  #   its controller confirms the assignment, so a revoked segment is never reattached.
  # - A draining worker delivers nothing more. It waits for the acknowledgements of what it
  #   delivered and their broker receipts, then closes its subscription.
  # - A released worker replies {:segment_released, self()} and stays, idle, until its
  #   controller removes it. A stopped child therefore always means its callback completed it,
  #   even to a controller that restarted in the meantime.

  use GenServer

  alias Pulsar.Backoff
  alias Pulsar.Consumer.Ack
  alias Pulsar.Consumer.Decoder
  alias Pulsar.Consumer.Flow
  alias Pulsar.Protocol
  alias Pulsar.Protocol.Binary.Pulsar.Proto, as: Binary
  alias Pulsar.Schema
  alias Pulsar.Topology.Resolver

  require Logger

  @handoff_warning_backoff 2_000

  defstruct [
    :client,
    :topic,
    :base_topic,
    :partition,
    :segment,
    # [] when the segment is assigned whole, its key buckets when it is shared.
    :bucket_ranges,
    :connection_slot,
    :subscription_name,
    :subscription_type,
    :consumer_id,
    :consumer_name,
    :callback_module,
    :callback_state,
    :init_args,
    :startup_delay_ms,
    :startup_jitter_ms,
    :broker_pid,
    :broker_monitor,
    :controller,
    {:phase, :waiting},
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
    :acks,
    {:chunked_message_contexts, %{}},
    :max_pending_chunked_messages,
    :expire_incomplete_chunked_message_after,
    :chunk_cleanup_interval,
    :schema,
    # Deliveries the callback has not acknowledged yet, in the order it received them.
    {:pending, %{}},
    {:sequence, 0},
    # Acknowledgements the broker has not confirmed yet.
    {:receipts, %{}}
  ]

  @type phase :: :waiting | :active | :draining | :released

  @type t :: %__MODULE__{
          topic: String.t(),
          base_topic: String.t(),
          segment: non_neg_integer(),
          bucket_ranges: [Binary.IntRange.t()],
          consumer_id: integer(),
          callback_module: module(),
          callback_state: term(),
          broker_pid: pid() | nil,
          controller: pid() | nil,
          phase: phase(),
          ready: boolean(),
          acks: Ack.t(),
          pending: %{Ack.cursor_position() => {non_neg_integer(), Binary.MessageIdData.t()}},
          sequence: non_neg_integer(),
          receipts: %{reference() => true}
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
  Starts the worker of one assigned segment, waiting for its controller to confirm the
  assignment.
  """
  def start_link(opts), do: GenServer.start_link(__MODULE__, opts)

  ## GenServer Callbacks

  @impl true
  def init(opts) do
    # A worker is taken out of the tree by its parent rather than by exiting, and an untrapped
    # child is killed outright by that - skipping terminate/2, and with it the callback's.
    Process.flag(:trap_exit, true)

    state = %{
      struct(__MODULE__, opts)
      | consumer_id: System.unique_integer([:positive, :monotonic]),
        consumer_name: Keyword.get(opts, :name),
        acks: Ack.new(Keyword.take(opts, [:batch_index_ack_enabled, :ack_type])),
        schema: build_schema(Keyword.get(opts, :schema))
    }

    {:ok, state}
  end

  @impl true
  def handle_continue(:attach, state) do
    jitter = if state.startup_jitter_ms > 0, do: :rand.uniform(state.startup_jitter_ms), else: 0
    delay = state.startup_delay_ms + jitter

    if delay > 0 do
      # By timer rather than by sleeping, so that a shutdown still reaches terminate/2.
      Process.send_after(self(), :subscribe_now, delay)
      {:noreply, state}
    else
      attempt_subscribe(state, 0, Backoff.deadline())
    end
  end

  def handle_continue(:send_initial_flow, state) do
    result = if state.flow_initial > 0, do: Flow.grant(state, state.flow_initial), else: {:ok, state}

    case result do
      {:ok, state} ->
        schedule_chunk_cleanup(state.chunk_cleanup_interval)
        {:noreply, %{state | broker_monitor: Process.monitor(state.broker_pid)}, {:continue, :init_callback}}

      {:error, reason} ->
        {:stop, reason, state}
    end
  end

  def handle_continue(:init_callback, state) do
    case state.callback_module.init(state.init_args, context(state)) do
      {:ok, callback_state} -> {:noreply, %{state | callback_state: callback_state, ready: true}}
      {:error, reason} -> {:stop, reason, state}
    end
  end

  def handle_continue(:release, state) do
    close = %Binary.CommandCloseConsumer{consumer_id: state.consumer_id}

    case Pulsar.Broker.send_request(state.broker_pid, close) do
      {:ok, _response} ->
        Pulsar.Broker.forget_consumer(state.broker_pid, state.consumer_id)
        Process.demonitor(state.broker_monitor, [:flush])
        release(%{state | broker_pid: nil, broker_monitor: nil})

      {:error, reason} ->
        {:stop, {:segment_close_failed, reason}, state}
    end
  end

  @impl true
  def handle_info({:segment_assignment, status, controller}, state) do
    handle_assignment(status, %{state | controller: controller})
  end

  def handle_info(:subscribe_now, %__MODULE__{phase: :active, broker_pid: nil} = state) do
    attempt_subscribe(state, 0, Backoff.deadline())
  end

  def handle_info({:retry_subscribe, backoff, deadline}, %__MODULE__{phase: :active, broker_pid: nil} = state) do
    attempt_subscribe(state, backoff, deadline)
  end

  # Left over from an attachment this worker gave up when its segment was revoked.
  def handle_info(:subscribe_now, state), do: {:noreply, state}
  def handle_info({:retry_subscribe, _backoff, _deadline}, state), do: {:noreply, state}

  def handle_info({:broker_message, %Binary.CommandCloseConsumer{}}, state) do
    {:stop, :broker_close_requested, state}
  end

  # A sealed segment that has been read to its end. The topic goes on in the segments that
  # replaced it, so the callback is not told.
  def handle_info({:broker_message, %Binary.CommandReachedEndOfTopic{}}, state) do
    Logger.debug("Consumer #{state.consumer_id} drained sealed segment #{state.segment} of #{state.base_topic}")
    {:noreply, state}
  end

  # The broker sends what a draining worker no longer delivers to the segment's next owner.
  def handle_info({:broker_message, _delivery}, %__MODULE__{phase: phase} = state) when phase != :active,
    do: {:noreply, state}

  def handle_info({:broker_message, delivery}, state) do
    {messages, skipped_ids, permits, chunks} =
      Decoder.decode(
        delivery,
        state.chunked_message_contexts,
        state.max_pending_chunked_messages,
        fn -> consumer_metadata(state) end
      )

    state =
      %{state | chunked_message_contexts: chunks}
      |> Flow.consume(permits)
      |> record_skipped_ids(skipped_ids)

    case Enum.reduce_while(messages, {:cont, state}, &deliver/2) do
      {:cont, state} -> {:noreply, Flow.refill(state, permits)}
      {:stop, reason, state} -> {:stop, reason, state}
    end
  end

  def handle_info({ref, response}, %__MODULE__{receipts: receipts} = state) when is_map_key(receipts, ref) do
    case response do
      {:ok, %Binary.CommandAckResponse{error: nil}} ->
        state = %{state | receipts: Map.delete(receipts, ref)}
        {:noreply, state, drain_continue(state)}

      error ->
        {:stop, {:stream_ack_failed, error}, state}
    end
  end

  def handle_info(:cleanup_expired_chunks, state) do
    chunks =
      Decoder.expire(
        state.chunked_message_contexts,
        state.expire_incomplete_chunked_message_after,
        fn -> consumer_metadata(state) end
      )

    schedule_chunk_cleanup(state.chunk_cleanup_interval)
    {:noreply, %{state | chunked_message_contexts: chunks}}
  end

  def handle_info({:DOWN, ref, :process, broker_pid, reason}, %__MODULE__{broker_monitor: ref} = state) do
    Logger.info("Broker #{inspect(broker_pid)} crashed: #{inspect(reason)}, consumer will restart")
    {:stop, :broker_crashed, state}
  end

  # Trapping exits solely to run terminate/2 must preserve the exit reason an untrapped process
  # would receive. In particular, transient children must remain stopped after a linked shutdown.
  def handle_info({:EXIT, _pid, :normal}, state), do: {:noreply, state}

  def handle_info({:EXIT, pid, reason}, state) do
    Logger.info("#{inspect(pid)} exited: #{inspect(reason)}, consumer stopping")
    {:stop, reason, state}
  end

  def handle_info(_message, %__MODULE__{ready: false} = state), do: {:noreply, state}

  def handle_info(message, state) do
    case state.callback_module.handle_info(message, state.callback_state) do
      {:noreply, callback_state} -> {:noreply, %{state | callback_state: callback_state}}
      {:noreply, callback_state, timeout} -> {:noreply, %{state | callback_state: callback_state}, timeout}
      {:stop, reason, callback_state} -> {:stop, reason, %{state | callback_state: callback_state}}
    end
  end

  @impl true
  def handle_call(:ready?, _from, state), do: {:reply, state.ready and state.phase == :active, state}
  def handle_call(:topic, _from, state), do: {:reply, state.topic, state}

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
    state = acknowledge(state, message_ids, nil)
    {:reply, :ok, state, drain_continue(state)}
  end

  # A later cumulative acknowledgement would cover a delivery the callback gave up on. Exiting
  # lets the broker replay it, in order, when the segment reattaches.
  def handle_call({:nack, message_ids}, _from, state) when is_list(message_ids) do
    case Enum.filter(message_ids, &Map.has_key?(state.pending, Ack.cursor_position(&1))) do
      [] ->
        {:reply, :ok, state}

      pending ->
        report_nacked(state, pending)
        {:stop, {:stream_delivery_failed, :nack}, :ok, state}
    end
  end

  def handle_call(_request, _from, %__MODULE__{ready: false} = state), do: {:reply, {:error, :not_ready}, state}

  def handle_call(request, from, state) do
    case state.callback_module.handle_call(request, from, state.callback_state) do
      {:reply, reply, callback_state} -> {:reply, reply, %{state | callback_state: callback_state}}
      {:reply, reply, callback_state, timeout} -> {:reply, reply, %{state | callback_state: callback_state}, timeout}
      {:noreply, callback_state} -> {:noreply, %{state | callback_state: callback_state}}
      {:noreply, callback_state, timeout} -> {:noreply, %{state | callback_state: callback_state}, timeout}
      {:stop, reason, reply, callback_state} -> {:stop, reason, reply, %{state | callback_state: callback_state}}
      {:stop, reason, callback_state} -> {:stop, reason, %{state | callback_state: callback_state}}
    end
  end

  @impl true
  def handle_cast(_request, %__MODULE__{ready: false} = state), do: {:noreply, state}

  def handle_cast(request, state) do
    case state.callback_module.handle_cast(request, state.callback_state) do
      {:noreply, callback_state} -> {:noreply, %{state | callback_state: callback_state}}
      {:noreply, callback_state, timeout} -> {:noreply, %{state | callback_state: callback_state}, timeout}
      {:stop, reason, callback_state} -> {:stop, reason, %{state | callback_state: callback_state}}
    end
  end

  @impl true
  def terminate(reason, state) do
    terminate_callback(reason, state)
    :ok
  end

  # A failed delivery exits the worker so that the broker replays it. The report would otherwise
  # carry the delivery and the callback state.
  @impl true
  def format_status(%{reason: {:stream_delivery_failed, _reason}} = status) do
    status
    |> Map.replace(:message, :redacted)
    |> Map.replace(:state, :redacted)
    |> Map.replace(:log, [])
  end

  def format_status(status), do: status

  ## Assignment

  defp handle_assignment(:assigned, %__MODULE__{phase: :waiting} = state),
    do: {:noreply, %{state | phase: :active}, {:continue, :attach}}

  defp handle_assignment(:revoked, %__MODULE__{phase: :waiting} = state), do: release(state)

  defp handle_assignment(:assigned, %__MODULE__{phase: :active} = state), do: {:noreply, state}

  # Nothing to hand over before the subscription exists.
  defp handle_assignment(:revoked, %__MODULE__{phase: :active, broker_pid: nil} = state), do: release(state)

  defp handle_assignment(:revoked, %__MODULE__{phase: :active} = state) do
    :telemetry.execute(
      [:pulsar, :consumer, :segment, :draining],
      %{pending: map_size(state.pending)},
      Map.put(consumer_metadata(state), :worker, self())
    )

    state = %{state | phase: :draining}
    {:noreply, state, drain_continue(state)}
  end

  # A drain finishes even if the segment is assigned again: what was not delivered while it
  # drained comes back only once the subscription closes. The controller then starts afresh.
  defp handle_assignment(_status, %__MODULE__{phase: :draining} = state), do: {:noreply, state}

  defp handle_assignment(_status, %__MODULE__{phase: :released} = state), do: release(state)

  # The callback's part ends with the release. Removing the idle worker later then waits on no
  # callback cleanup, and nothing more reaches the callback in the meantime.
  defp release(state) do
    state = terminate_callback({:shutdown, :segment_released}, state)
    if state.controller, do: send(state.controller, {:segment_released, self()})
    {:noreply, %{state | phase: :released}}
  end

  defp drain_continue(%__MODULE__{phase: :draining, pending: pending, receipts: receipts})
       when map_size(pending) == 0 and map_size(receipts) == 0, do: {:continue, :release}

  defp drain_continue(_state), do: :infinity

  ## Subscription

  defp attempt_subscribe(state, backoff, deadline) do
    case subscribe(state) do
      {:ok, broker_pid} ->
        {:noreply, %{state | broker_pid: broker_pid}, {:continue, :send_initial_flow}}

      # The broker deletes a sealed segment's topic once it is garbage collected, which can reach
      # the worker before the assignment that drops the segment reaches its controller.
      {:error, {:lookup_failed, :TopicNotFound}} ->
        segment_gone(state)

      {:error, {:TopicNotFound, _message}} ->
        segment_gone(state)

      {:error, reason} ->
        case retry_in(state, reason, backoff, deadline) do
          {:retry, wait, next} ->
            Process.send_after(self(), {:retry_subscribe, next, deadline}, wait)
            {:noreply, state}

          :give_up ->
            Logger.error("Consumer for #{state.topic} cannot subscribe: #{inspect(reason)}")
            {:stop, reason, state}
        end
    end
  end

  defp segment_gone(state) do
    Logger.info("Segment #{state.segment} of #{state.base_topic} no longer exists; its consumer stops")
    {:stop, :normal, state}
  end

  # The previous owner can still hold the Exclusive slot or the previous dispatch mode while it
  # drains. The broker answers a draining owner and a lasting conflict alike, so the retries go on
  # and their warnings are spaced by the backoff.
  defp retry_in(state, {:ConsumerBusy, message} = reason, backoff, deadline) do
    if handoff_busy?(message) do
      wait = Backoff.next(backoff)

      if wait >= @handoff_warning_backoff do
        Logger.warning("Waiting to attach #{state.topic} to subscription #{state.subscription_name}: #{inspect(reason)}")
      end

      {:retry, wait, wait}
    else
      Backoff.retry_in(reason, backoff, deadline)
    end
  end

  defp retry_in(_state, reason, backoff, deadline), do: Backoff.retry_in(reason, backoff, deadline)

  defp handoff_busy?("Exclusive consumer is already connected" <> _), do: true
  defp handoff_busy?("Subscription is of different type. Active subscription type of 'Exclusive'" <> _), do: true
  defp handoff_busy?("Subscription is of different type. Active subscription type of 'Key_Shared'" <> _), do: true
  defp handoff_busy?(_message), do: false

  defp subscribe(state) do
    with {:ok, broker_pid} <-
           Resolver.lookup_topic(state.topic, client: state.client, connection_slot: state.connection_slot),
         :ok <- Pulsar.Broker.register_consumer(broker_pid, state.consumer_id, self()),
         {:ok, _response} <- Pulsar.Broker.send_request(broker_pid, subscribe_command(state)) do
      {:ok, broker_pid}
    end
  end

  defp subscribe_command(state) do
    %Binary.CommandSubscribe{
      topic: state.topic,
      subscription: state.subscription_name,
      subType: Protocol.to_subscription_type(state.subscription_type),
      consumer_id: state.consumer_id,
      consumer_name: state.consumer_name,
      initialPosition: initial_position(state.initial_position),
      durable: state.durable,
      force_topic_creation: state.force_create_topic,
      read_compacted: state.read_compacted,
      schema: Schema.to_binary(state.schema),
      keySharedMeta: bucket_dispatch(state.bucket_ranges),
      metadata: managed_metadata(state.topic)
    }
  end

  defp initial_position(:latest), do: :Latest
  defp initial_position(:earliest), do: :Earliest

  defp bucket_dispatch([]), do: nil

  defp bucket_dispatch(ranges) do
    %Binary.KeySharedMeta{keySharedMode: :STICKY, hashRanges: ranges, entryBucketDispatch: true}
  end

  # A legacy segment topic is a persistent:// topic the controller manages.
  defp managed_metadata("persistent://" <> _), do: [%Binary.KeyValue{key: "__pulsar.v5.managed", value: "true"}]
  defp managed_metadata(_topic), do: []

  ## Delivery

  defp deliver(%Pulsar.Message{} = message, {:cont, state}) do
    # Every unusable delivery, including an incomplete chunked message, goes to its own callback
    # so handle_message/2 can trust what it is given.
    result =
      if Pulsar.Message.valid?(message) do
        state.callback_module.handle_message(message, state.callback_state)
      else
        state.callback_module.handle_invalid_message(message, state.callback_state)
      end

    ids = List.wrap(message.message_id)
    state = track_delivery(state, ids)

    case result do
      {:ok, callback_state} ->
        {:cont,
         {:cont, %{acknowledge(state, ids, Decoder.wire_validation_error(message)) | callback_state: callback_state}}}

      {:noreply, callback_state} ->
        {:cont, {:cont, %{state | callback_state: callback_state}}}

      # A later cumulative acknowledgement would cover this delivery. Exiting lets the broker
      # replay it when the segment reattaches, and leaves the rest of the batch unread.
      {:error, reason, callback_state} ->
        report_nacked(state, ids)
        {:halt, {:stop, {:stream_delivery_failed, reason}, %{state | callback_state: callback_state}}}

      {:stop, reason, callback_state} ->
        state = acknowledge(state, ids, Decoder.wire_validation_error(message))
        {:halt, {:stop, reason, %{state | callback_state: callback_state}}}
    end
  end

  defp track_delivery(state, ids) do
    {pending, sequence} =
      Enum.reduce(ids, {state.pending, state.sequence}, fn id, {pending, sequence} ->
        {Map.put_new(pending, Ack.cursor_position(id), {sequence, id}), sequence + 1}
      end)

    %{state | pending: pending, sequence: sequence}
  end

  defp acknowledge(state, [], _validation_error), do: state

  # Acknowledging a delivery acknowledges every earlier one on this worker. A partial batch may
  # replay if batch-index acknowledgements are disabled; the broker keeps its unread suffix.
  defp acknowledge(%__MODULE__{acks: %Ack{ack_type: :cumulative}} = state, ids, validation_error) do
    state = ack_message_ids(state, ids, validation_error)
    last = ids |> Enum.map(&Ack.cursor_position/1) |> Enum.max()
    %{state | pending: Map.reject(state.pending, fn {position, _delivery} -> position <= last end)}
  end

  # A bucket-shared subscription forbids cumulative acknowledgements on the wire, and its
  # buckets can be replayed out of ledger order. Every delivery this worker made up to the
  # acknowledged one is acknowledged individually, in delivery order.
  defp acknowledge(state, ids, validation_error) do
    last =
      Enum.reduce(ids, -1, fn id, last ->
        case Map.get(state.pending, Ack.cursor_position(id)) do
          {sequence, _id} -> max(last, sequence)
          nil -> last
        end
      end)

    {acknowledged, pending} = Map.split_with(state.pending, fn {_position, {sequence, _id}} -> sequence <= last end)
    ids = for {_position, {_sequence, id}} <- acknowledged, do: id
    ack_message_ids(%{state | pending: pending}, ids, validation_error)
  end

  defp record_skipped_ids(%__MODULE__{acks: %Ack{ack_type: :cumulative}} = state, _skipped_ids), do: state
  defp record_skipped_ids(state, skipped_ids), do: ack_message_ids(state, skipped_ids, nil)

  defp ack_message_ids(state, message_ids, validation_error) do
    case Ack.record_ack(state.acks, message_ids) do
      {[], acks} -> %{state | acks: acks}
      {ids, acks} -> send_ack(%{state | acks: acks}, ids, validation_error)
    end
  end

  # A drain waits for the broker to confirm every acknowledgement before closing the
  # subscription, so each is sent as a request.
  defp send_ack(state, message_ids, validation_error) do
    command = %Binary.CommandAck{
      consumer_id: state.consumer_id,
      ack_type: Protocol.to_ack_type(state.acks.ack_type),
      message_id: message_ids,
      validation_error: validation_error
    }

    ref = Pulsar.Broker.send_ack_with_receipt(state.broker_pid, command)
    %{state | receipts: Map.put(state.receipts, ref, true)}
  end

  defp report_nacked(state, ids) do
    :telemetry.execute([:pulsar, :consumer, :message, :nacked], %{count: length(ids)}, consumer_metadata(state))
  end

  ## Helpers

  defp terminate_callback(_reason, %__MODULE__{ready: false} = state), do: state

  defp terminate_callback(reason, state) do
    try do
      state.callback_module.terminate(reason, state.callback_state)
    rescue
      error -> Logger.warning("Error in callback terminate function: #{inspect(error)}")
    end

    %{state | ready: false}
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

  # The metadata Pulsar.Consumer.Worker reports, so that both kinds of events group the same way.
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

  defp schedule_chunk_cleanup(interval) when interval in [false, nil], do: :ok

  defp schedule_chunk_cleanup(interval) when is_integer(interval) and interval > 0 do
    Process.send_after(self(), :cleanup_expired_chunks, interval)
    :ok
  end

  defp build_schema(nil), do: nil

  defp build_schema(opts) when is_list(opts) do
    case Schema.new(opts) do
      {:ok, schema} -> schema
      {:error, reason} -> raise ArgumentError, "invalid schema: #{inspect(reason)}"
    end
  end
end
