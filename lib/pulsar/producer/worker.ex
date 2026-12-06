defmodule Pulsar.Producer.Worker do
  @moduledoc false

  # The GenServer behind a single producer. Pulsar.Producer starts one for the
  # topic or for each partition, each under a supervisor of its own.

  use GenServer

  alias Pulsar.Backoff
  alias Pulsar.Hash
  alias Pulsar.Protocol
  alias Pulsar.Protocol.Binary.Pulsar.Proto, as: Binary
  alias Pulsar.Schema
  alias Pulsar.Topic
  alias Pulsar.Topology.Resolver

  require Logger

  # Checksum and size prefixes around the metadata, the CommandSend framing, and slack for the
  # chunk counters once their real values are known.
  @chunk_framing_overhead 64

  # The send errors that are about an entry itself, which answer its callers. Any other is the
  # broker failing to store it, which the producer recovers from by registering again.
  @entry_errors [:ChecksumError, :NotAllowedError, :TopicTerminatedError]

  # Stands in while the budget is measured, so a message that turns out not to need chunking
  # never generates a uuid. Only its encoded length matters here.
  @uuid_placeholder "00000000-0000-0000-0000-000000000000"

  # A worker's kept epoch, in the :atomics its child specification gives it (see Pulsar.Topology.Root):
  # topic epoch n is kept as n + 1.
  @no_epoch 0
  @fenced -1

  # The broker's -1, as it arrives over an unsigned 64-bit field.
  @unpersisted 18_446_744_073_709_551_615

  defstruct [
    :client,
    :topic,
    :base_topic,
    :partition,
    :connection_slot,
    :producer_id,
    :producer_name,
    :broker_pid,
    :broker_monitor,
    {:sequence_id, 0},
    {:pending_frames, %{}},
    {:pending_messages, 0},
    :send_timeout,
    :send_timeout_timer,
    :max_pending_messages,
    :access_mode,
    :compression,
    :compression_level,
    {:ready, false},
    # Lost its broker after registering, and registering again. Sends are taken meanwhile and go
    # out once it has.
    {:reconnecting, false},
    # How long it waited before registering again after the last send error that made it, which
    # grows while they keep coming and starts over once the broker stores something.
    {:send_error_backoff, 0},
    # The connection it stays registered with while it waits to register again after a send error,
    # whose receipts may still come.
    :registered_on,
    # The highest sequence id the broker had stored for this producer when it last registered.
    {:persisted_sequence_id, -1},
    :registration_request_id,
    :topic_epoch,
    # Why the broker fenced it off for good, once it has.
    :fenced,
    # Its topic epoch or fence, kept for the worker that replaces it.
    :kept_epoch,
    :chunking_enabled,
    :max_message_size,
    :broker_max_message_size,
    :batch_enabled,
    {:batch, []},
    {:batched, 0},
    # The bytes the batch's messages take, encoded, against :batch_max_bytes.
    {:batch_bytes, 0},
    :batch_started_at,
    :batch_size,
    :batch_max_bytes,
    :batch_builder,
    :batch_flush_timer,
    :flush_interval,
    :schema,
    :schema_version,
    # The segment of a scalable topic this worker publishes to, its entry-bucket splits, the sends
    # its router gave it before it first registered, newest first, and whether the segment has
    # been sealed and the worker has handed back what it had not had acknowledged. See
    # Pulsar.Producer.Router.
    :segment,
    {:entry_bucket_splits, []},
    {:waiting, []},
    {:sealed, false}
  ]

  @type t :: %__MODULE__{
          topic: String.t(),
          base_topic: String.t(),
          partition: non_neg_integer() | nil,
          connection_slot: non_neg_integer(),
          producer_id: integer(),
          producer_name: String.t() | nil,
          broker_pid: pid(),
          broker_monitor: reference(),
          sequence_id: integer(),
          # Each send keeps its frame, so that it can be sent again after a reconnection.
          pending_frames: %{integer() => {[GenServer.from()], map() | nil, integer(), iodata()}},
          pending_messages: non_neg_integer(),
          send_timeout: pos_integer() | false | nil,
          send_timeout_timer: reference() | nil,
          max_pending_messages: pos_integer() | false | nil,
          access_mode: atom(),
          compression: :none | :lz4 | :zlib | :snappy | :zstd,
          compression_level: -22..22 | nil,
          ready: boolean(),
          reconnecting: boolean(),
          persisted_sequence_id: integer(),
          registered_on: pid() | nil,
          registration_request_id: integer() | nil,
          topic_epoch: integer() | nil,
          fenced: {:ProducerFenced, String.t()} | nil,
          kept_epoch: :atomics.atomics_ref(),
          chunking_enabled: boolean(),
          max_message_size: non_neg_integer(),
          broker_max_message_size: pos_integer() | nil,
          batch_enabled: boolean(),
          batch: list({map(), GenServer.from()}),
          batched: non_neg_integer(),
          batch_bytes: non_neg_integer(),
          batch_started_at: integer() | nil,
          batch_size: non_neg_integer(),
          batch_max_bytes: pos_integer() | false | nil,
          batch_builder: :default | :key_based,
          batch_flush_timer: reference() | nil,
          flush_interval: non_neg_integer(),
          schema: Schema.t() | nil,
          schema_version: binary() | nil
        }

  ## Public API

  @doc """
  Starts one producer process.

  Takes `Pulsar.Producer`'s options, already validated against `Pulsar.Producer.Options`
  and given the `:name` of this worker within its topology.
  """
  def start_link(opts), do: GenServer.start_link(__MODULE__, opts)

  @spec ready?(pid(), timeout()) :: boolean()
  def ready?(producer, timeout), do: GenServer.call(producer, :ready?, timeout)

  ## GenServer Callbacks

  @impl true
  def init(opts) do
    Process.flag(:trap_exit, true)

    topic = Keyword.fetch!(opts, :topic)
    name = Keyword.get(opts, :name)
    producer_id = System.unique_integer([:positive, :monotonic])

    {compression, compression_level} = split_compression(Keyword.fetch!(opts, :compression))

    # Option names and struct field names are the same, so struct/2 carries them across
    # and ignores the topology options that are not part of a producer's state.
    state = %{
      struct(__MODULE__, opts)
      | producer_id: producer_id,
        producer_name: name,
        compression: compression,
        compression_level: compression_level,
        schema: build_schema(Keyword.get(opts, :schema))
    }

    case :atomics.get(state.kept_epoch, 1) do
      @fenced ->
        Logger.debug("Starting producer #{producer_id} for topic #{topic}, fenced off by a newer one")
        {:ok, %{state | fenced: {:ProducerFenced, "Topic epoch has already moved"}}}

      @no_epoch ->
        Logger.debug("Starting producer #{producer_id} for topic #{topic}")
        start_registering(state, opts)

      kept ->
        Logger.debug("Starting producer #{producer_id} for topic #{topic} (restoring topic_epoch: #{kept - 1})")
        start_registering(%{state | topic_epoch: kept - 1}, opts)
    end
  end

  defp start_registering(state, opts) do
    startup_delay_ms = Keyword.fetch!(opts, :startup_delay_ms)
    startup_jitter_ms = Keyword.fetch!(opts, :startup_jitter_ms)

    if startup_delay_ms + startup_jitter_ms > 0 do
      {:ok, state, {:continue, {:startup_delay, startup_delay_ms, startup_jitter_ms}}}
    else
      {:ok, state, {:continue, :register_producer}}
    end
  end

  defp split_compression({:zstd, opts}), do: {:zstd, Keyword.fetch!(opts, :level)}
  defp split_compression(codec), do: {codec, nil}

  # By timer rather than by sleeping: a worker that traps exits is only shut down while it is
  # reading its mailbox, and one asleep in a callback is killed after the shutdown timeout.
  @impl true
  def handle_continue({:startup_delay, base_delay_ms, jitter_ms}, state) do
    jitter = if jitter_ms > 0, do: :rand.uniform(jitter_ms), else: 0
    total_delay_ms = base_delay_ms + jitter

    Logger.debug("Producer waiting #{total_delay_ms}ms (base: #{base_delay_ms}ms, jitter: #{jitter}ms)")
    Process.send_after(self(), :register_now, total_delay_ms)

    {:noreply, state}
  end

  def handle_continue(:register_producer, state) do
    attempt_register(state, 0)
  end

  def handle_continue(:monitor_broker, state) do
    broker_monitor = Process.monitor(state.broker_pid)
    state = %{state | broker_monitor: broker_monitor} |> resume() |> release_waiting()
    {:noreply, state, {:continue, :start_batch_timer}}
  end

  # The flush timer of a producer that registered before goes on through a reconnection.
  def handle_continue(:start_batch_timer, %__MODULE__{batch_flush_timer: timer} = state) when is_reference(timer),
    do: {:noreply, state}

  def handle_continue(:start_batch_timer, state) do
    timer_ref =
      if state.batch_enabled do
        Process.send_after(self(), :flush_batch, state.flush_interval)
      end

    {:noreply, %{state | batch_flush_timer: timer_ref}}
  end

  # A timer set before its segment was sealed finds nothing left to register.
  defp attempt_register(%__MODULE__{sealed: true} = state, _backoff), do: {:noreply, state}

  defp attempt_register(state, backoff) do
    case register(state) do
      {:ok, new_state} ->
        {:noreply, new_state, {:continue, :monitor_broker}}

      {:error, reason} ->
        if segment_gone?(state, reason),
          do: await_hand_back(state),
          else: register_failed(state, reason, backoff)
    end
  end

  # A sealed segment takes no more messages. What its worker holds goes back to its router,
  # which is told of the seal by the layout that replaces the segment.
  # One the broker has since dropped is gone too, whether the lookup or the registration finds
  # out: its layout reaches the router once the watch catches up, as after missing the seal.
  # A regular topic's partition that is missing is not: it is retried, as any refusal is. A
  # migration terminates it, but deletes it only once its layout has sealed it.
  defp segment_gone?(%__MODULE__{segment: segment} = state, reason) when is_integer(segment) do
    case reason do
      {:TopicTerminatedError, _msg} -> true
      {:lookup_failed, :TopicNotFound} -> Topic.segment?(state.topic)
      {:TopicNotFound, _msg} -> Topic.segment?(state.topic)
      _other -> false
    end
  end

  defp segment_gone?(_state, _reason), do: false

  # The broker fences off a producer whose epoch is older than the topic's, as a newer producer
  # has had the topic since. It would never let this one back, and a fencing one would evict the
  # newer one each time it asked, so it stops asking, as the Java client's does, and answers every
  # send with the fence. Started again, it asks as a new producer would. Any other fence is a held
  # topic.
  defp register_failed(state, reason, backoff) do
    cond do
      superseded?(reason) ->
        :atomics.put(state.kept_epoch, 1, @fenced)

        Logger.warning(
          "Producer #{state.producer_name} for #{state.topic} was fenced off by a newer one; it stops asking"
        )

        {:noreply, %{fail_pending(state, reason) | topic_epoch: nil, reconnecting: false, fenced: reason}}

      Backoff.retryable?(reason) ->
        retry_register(state, reason, backoff)

      true ->
        Logger.error("Producer for #{state.topic} cannot register: #{inspect(reason)}")
        {:stop, reason, fail_pending(state, reason)}
    end
  end

  defp superseded?({:ProducerFenced, message}), do: message =~ "Topic epoch has already moved"
  defp superseded?(_reason), do: false

  defp keep_epoch(_state, nil), do: :ok
  defp keep_epoch(state, epoch), do: :atomics.put(state.kept_epoch, 1, epoch + 1)

  defp retry_register(state, reason, backoff) do
    wait = Backoff.next(backoff)

    Logger.log(
      Backoff.log_level(wait),
      "Producer for #{state.topic} cannot register: #{inspect(reason)}; retrying in #{wait}ms"
    )

    Process.send_after(self(), {:retry_register, wait}, wait)
    {:noreply, state}
  end

  defp register(state) do
    case Resolver.lookup_topic(state.topic,
           client: state.client,
           connection_slot: state.connection_slot
         ) do
      {:ok, broker_pid} ->
        register_with_broker(state, broker_pid)

      {:error, _reason} = error ->
        error
    end
  catch
    # A connection can go down between being chosen and being called, as one does when every
    # connection is lost at once. Pulsar.Backoff decides whether that is worth another attempt,
    # as it does for the topology controller's lookups.
    :exit, reason -> {:error, {:resolver_failed, :exit, reason}}
  end

  @impl true
  def handle_call(:ready?, _from, state), do: {:reply, state.ready, state}

  @impl true
  def handle_cast({:send_message, payload, opts, from}, state) do
    {:noreply, do_send(payload, opts, from, now(), state)}
  end

  # From a scalable topic's router, with when the router first took it: a send's `:send_timeout`
  # runs from then, however it moved between segments.
  # One the router has already answered for running out of time is not sent: its caller may
  # have sent it again.
  def handle_cast({:send_message, payload, opts, from, taken_at}, state) do
    if overdue?(state, taken_at) do
      {:noreply, refuse(state, from, :send_timeout)}
    else
      {:noreply, payload |> do_send(opts, from, taken_at, state) |> rearm_send_timeout(taken_at)}
    end
  end

  defp overdue?(%__MODULE__{send_timeout: timeout}, _taken_at) when timeout in [false, nil], do: false
  defp overdue?(state, taken_at), do: now() - taken_at >= state.send_timeout

  defp do_send(_payload, _opts, from, _taken_at, %__MODULE__{fenced: {:ProducerFenced, _message} = fenced} = state),
    do: refuse(state, from, fenced)

  # A segment's router sends to it as soon as it starts. It waits to encode those sends until it
  # has registered: the broker's answer says which sequence id comes next, which a worker that
  # restarted under the same producer name cannot know before.
  defp do_send(payload, opts, from, taken_at, %__MODULE__{ready: false, reconnecting: false, segment: segment} = state)
       when is_integer(segment) do
    if queue_full?(state) do
      refuse(state, from, :producer_queue_full)
    else
      waiting = [{payload, opts, from, taken_at} | state.waiting]
      maybe_schedule_send_timeout(%{park_send(state) | waiting: waiting})
    end
  end

  defp do_send(_payload, _opts, from, _taken_at, %__MODULE__{ready: false, reconnecting: false} = state) do
    Logger.warning("Producer #{state.producer_name} is waiting, cannot send message")

    refuse(state, from, :not_ready)
  end

  defp do_send(payload, opts, from, taken_at, state) do
    if queue_full?(state) do
      refuse(state, from, :producer_queue_full)
    else
      publish_or_batch(payload, opts, from, taken_at, state)
    end
  end

  defp refuse(state, from, reason) do
    GenServer.reply(from, {:error, reason})

    state
  end

  defp queue_full?(%__MODULE__{max_pending_messages: limit}) when limit in [false, nil], do: false

  defp queue_full?(%__MODULE__{} = state), do: state.pending_messages >= state.max_pending_messages

  # Parked, not accepted: a send answered synchronously never waits. A chunked message parks once.
  defp park_send(%__MODULE__{} = state), do: %{state | pending_messages: state.pending_messages + 1}

  # The only decrement, so the count cannot drift. `terminate/2` is the exception: no state left.
  defp answer(%__MODULE__{} = state, callers, reply) do
    Enum.each(callers, fn from -> GenServer.reply(from, reply) end)

    %{state | pending_messages: state.pending_messages - length(callers)}
  end

  # Answers everyone a pending send owes and stops tracking it. A chunk takes the rest of its
  # message with it: nothing can complete it now.
  defp resolve_send(%__MODULE__{} = state, sequence_id, reply) do
    case Map.pop(state.pending_frames, sequence_id) do
      {nil, _pending} ->
        :error

      {{callers, metadata, _sent_at, _frame}, pending} ->
        pending = drop_chunks_of(pending, metadata)
        {:ok, callers, answer(%{state | pending_frames: pending}, callers, reply)}
    end
  end

  defp drop_chunks_of(pending, %{uuid: uuid}), do: Map.reject(pending, &chunk_of?(&1, uuid))
  defp drop_chunks_of(pending, _metadata), do: pending

  defp publish_or_batch(payload, opts, from, taken_at, %{batch_enabled: true} = state) do
    if delayed?(opts) do
      # A delay names the entry and SingleMessageMetadata has no field for one, so this cannot
      # ride in a batch. What is pending goes first, or it would overtake earlier messages.
      send_unbatched(payload, opts, from, taken_at, do_flush_batch(state))
    else
      add_to_batch(payload, opts, from, taken_at, state)
    end
  end

  defp publish_or_batch(payload, opts, from, taken_at, state), do: send_unbatched(payload, opts, from, taken_at, state)

  defp add_to_batch(payload, opts, from, taken_at, state) do
    message = %{
      payload: payload,
      partition_key: Keyword.get(opts, :partition_key),
      ordering_key: Keyword.get(opts, :ordering_key),
      properties: Keyword.get(opts, :properties),
      event_time: Keyword.get(opts, :event_time),
      taken_at: taken_at
    }

    message = Map.put(message, :size, byte_size(payload))

    # A message that would take the batch past its bound goes in the next one, so that messages
    # small enough to publish on their own are not refused together.
    state = if room_for?(state, message.size), do: state, else: do_flush_batch(state)

    state = park_send(state)
    new_batch = [{message, from} | state.batch]
    new_batched = state.batched + 1
    # Each message keeps the time it was taken, which for one a router took a while ago is older
    # than the rest. The batch's clock is its oldest, to schedule the timer by.
    started_at = min(state.batch_started_at || taken_at, taken_at)

    state = %{
      state
      | batch: new_batch,
        batched: new_batched,
        batch_bytes: state.batch_bytes + message.size,
        batch_started_at: started_at
    }

    if new_batched >= state.batch_size or state.batch_bytes >= batch_byte_limit(state) do
      do_flush_batch(state)
    else
      maybe_schedule_send_timeout(state)
    end
  end

  # An empty batch takes any message, as the Java client's does: one too large for the bound on
  # its own is published as a batch of one.
  defp room_for?(%__MODULE__{batch: []}, _size), do: true
  defp room_for?(state, size), do: state.batch_bytes + size <= batch_byte_limit(state)

  # :batch_max_bytes, in payload bytes counted uncompressed, as the Java client counts them, or the
  # broker's limit without it. Compression and an entry's own framing are only known once it is
  # encoded: publish_batch/2 splits one that the broker would refuse, so that messages each small
  # enough to publish are not refused together.
  defp batch_byte_limit(%__MODULE__{batch_max_bytes: bound}) when is_integer(bound), do: bound
  defp batch_byte_limit(%__MODULE__{broker_max_message_size: limit}) when is_integer(limit), do: limit
  defp batch_byte_limit(_state), do: :infinity

  defp send_unbatched(payload, opts, from, taken_at, state) do
    # Compression covers the whole message and the split comes after it, so a chunk is a slice
    # of compressed bytes rather than compressed on its own.
    base_metadata = build_message_metadata(payload, opts, state)
    compressed_payload = maybe_compress(base_metadata, payload, state.compression_level)

    case maybe_chunk(compressed_payload, base_metadata, state) do
      {:ok, messages} -> publish_messages(messages, base_metadata, from, taken_at, state)
      {:error, reason} -> refuse(state, from, reason)
    end
  end

  # One send time for the whole message: its chunks share a deadline, as they share a caller.
  defp publish_messages(messages, base_metadata, from, sent_at, state) do
    result =
      Enum.reduce_while(messages, {:ok, state}, fn {chunk_payload, chunk_metadata}, {:ok, acc_state} ->
        sequence_id = acc_state.sequence_id + 1

        command_send = %Binary.CommandSend{
          producer_id: acc_state.producer_id,
          sequence_id: sequence_id,
          is_chunk: not is_nil(chunk_metadata)
        }

        message_metadata = apply_chunk_metadata(base_metadata, sequence_id, chunk_metadata)
        encoded_message = Protocol.encode(command_send, message_metadata, chunk_payload)

        case transmit(acc_state, encoded_message) do
          :ok ->
            emit_message_sent(chunk_metadata, chunk_payload, sequence_id, acc_state)

            new_pending =
              Map.put(acc_state.pending_frames, sequence_id, {[from], chunk_metadata, sent_at, encoded_message})

            new_state = %{acc_state | sequence_id: sequence_id, pending_frames: new_pending}
            {:cont, {:ok, new_state}}

          {:error, reason} ->
            {:halt, {:error, reason, acc_state}}
        end
      end)

    case result do
      {:ok, new_state} ->
        new_state |> park_send() |> maybe_schedule_send_timeout()

      # Rolling the counter back would reissue sequence ids still in flight, which the
      # broker's deduplication reads as repeats. The pending entries do go: a message missing
      # chunks can never complete, and its caller already has an error.
      {:error, reason, acc_state} ->
        refuse(%{acc_state | pending_frames: state.pending_frames}, from, reason)
    end
  end

  # A connection that goes down, one that reconnects and a broker that closes the producer are
  # all routine: the producer registers again and sends what it is owed, in order. Only what it
  # cannot recover from ends it.
  @impl true
  def handle_info(
        {:DOWN, monitor_ref, :process, broker_pid, reason},
        %__MODULE__{broker_monitor: monitor_ref, broker_pid: broker_pid} = state
      ) do
    reconnect(state, {:broker_down, reason})
  end

  @impl true
  def handle_info(:register_now, state) do
    {:noreply, state, {:continue, :register_producer}}
  end

  def handle_info({:retry_register, backoff}, state) do
    attempt_register(state, backoff)
  end

  def handle_info({:EXIT, _pid, :normal}, state), do: {:noreply, state}

  def handle_info({:EXIT, broker_pid, :broker_disconnected}, %__MODULE__{broker_pid: broker_pid} = state) do
    reconnect(state, :broker_disconnected)
  end

  # From a connection this producer has already left.
  def handle_info({:EXIT, _broker_pid, :broker_disconnected}, state), do: {:noreply, state}

  def handle_info({:EXIT, pid, reason}, state) do
    Logger.info("#{inspect(pid)} exited: #{inspect(reason)}, producer stopping")

    {:stop, reason, state}
  end

  @impl true
  def handle_info(:expire_sends, state) do
    state = %{state | send_timeout_timer: nil}

    {:noreply, state |> expire_due_sends() |> maybe_schedule_send_timeout()}
  end

  @impl true
  def handle_info(:flush_batch, state) do
    state = do_flush_batch(state)
    timer_ref = Process.send_after(self(), :flush_batch, state.flush_interval)
    {:noreply, %{state | batch_flush_timer: timer_ref}}
  end

  # A topic with deduplication enabled acknowledges a send it discarded, using this in place of
  # the message id it never assigned. The send did reach the broker, so the caller is told so.
  @impl true
  def handle_info(
        {:send_receipt,
         %Binary.CommandSendReceipt{message_id: %{ledgerId: @unpersisted, entryId: @unpersisted}} = receipt},
        state
      ) do
    {:noreply, report_deduplicated(receipt, state)}
  end

  @impl true
  def handle_info({:send_receipt, %Binary.CommandSendReceipt{} = receipt}, state) do
    new_state =
      case Map.pop(state.pending_frames, receipt.sequence_id) do
        # A chunk resolves nothing on its own: the message is owed the rest of its receipts.
        {{callers, %{uuid: _} = chunk_metadata, sent_at, frame}, new_pending} ->
          handle_chunk_receipt(receipt, callers, chunk_metadata, {sent_at, frame}, new_pending, %{
            state
            | send_error_backoff: 0
          })

        {{callers, _metadata, _sent_at, _frame}, new_pending} ->
          answer(%{state | pending_frames: new_pending, send_error_backoff: 0}, callers, {:ok, receipt.message_id})

        # A chunk of a message that was given up on, which a partial send and a discarded chunk
        # both leave behind: the entry is gone, but what reached the broker is still answered.
        {nil, _} ->
          Logger.debug("Received receipt for untracked sequence_id #{receipt.sequence_id}")
          state
      end

    {:noreply, new_state}
  end

  @impl true
  # A sealed segment's worker keeps what the broker refused for that, to hand it back.
  def handle_info({:send_error, %Binary.CommandSendError{error: :TopicTerminatedError}}, state)
      when is_integer(state.segment), do: {:noreply, state}

  # The broker reports an entry's error under its highest sequence id, which for a batch is not the
  # one it is kept under. An error about the entry itself answers its callers, as the Java client
  # answers them. Any other, such as one the broker could not persist, is the broker's: the
  # producer registers again and sends again what it has not had acknowledged, as the Java client
  # does, rather than failing sends that would likely succeed once the broker recovers.
  def handle_info({:send_error, %Binary.CommandSendError{error: code} = error}, state) when code in @entry_errors do
    reply = {:error, {error.error, error.message}}

    with sequence_id when is_integer(sequence_id) <- entry_holding(state.pending_frames, error.sequence_id),
         {:ok, _callers, new_state} <- resolve_send(state, sequence_id, reply) do
      {:noreply, new_state}
    else
      _unknown ->
        Logger.warning("Received error for unknown sequence_id #{error.sequence_id}")
        {:noreply, state}
    end
  end

  # One that arrives while it is already away from the broker is about a send it will send again.
  def handle_info({:send_error, %Binary.CommandSendError{}}, %__MODULE__{broker_pid: nil} = state), do: {:noreply, state}

  # It stays registered with the connection, under the same producer id, so that the receipts
  # already on their way still reach it. The broker answers that id's registration with the
  # producer it still has, if it has one, as it answers the Java client.
  def handle_info({:send_error, %Binary.CommandSendError{} = error}, state) do
    Logger.warning("Broker could not store sequence_id #{error.sequence_id}: #{inspect(error.error)} #{error.message}")
    reconnect_later(state, {:send_error, error.error})
  end

  # Its router tells it, once the segment has been replaced. It answers the receipts already on
  # their way, each a send the broker stored, and leaves the rest unanswered: the router sends
  # them again to the segments that replaced this one, once told this worker has finished. It
  # stays up, idle, until the topology controller removes it. Told again, as by a router that
  # restarted, it has nothing left, and says so again.
  def handle_info({:segment_sealed, router}, %__MODULE__{sealed: true} = state) do
    send(router, {:handed_back, self()})
    {:noreply, state}
  end

  def handle_info({:segment_sealed, router}, state) do
    case leave_segment(state) do
      {:ok, state} ->
        {:noreply, hand_back(state, router)}

      # Its receipts may still come, so it cannot yet tell what the broker stored. It tries again
      # after what reached it meanwhile.
      :retry ->
        send(self(), {:segment_sealed, router})
        {:noreply, state}
    end
  end

  @impl true
  def handle_info({:broker_message, %Binary.CommandProducerSuccess{} = command}, state) do
    if state.registration_request_id == command.request_id do
      keep_epoch(state, command.topic_epoch)

      new_state =
        state
        |> Map.put(:ready, command.producer_ready)
        |> Map.put(:topic_epoch, command.topic_epoch)
        |> Map.put(:schema_version, command.schema_version)

      {:noreply, new_state |> resume() |> release_waiting()}
    else
      {:noreply, state}
    end
  end

  # The connection is still up, so it is told to forget the producer it closed.
  @impl true
  def handle_info({:broker_message, %Binary.CommandCloseProducer{}}, %__MODULE__{broker_pid: broker_pid} = state)
      when is_pid(broker_pid) do
    Pulsar.Broker.forget_producer(broker_pid, state.producer_id)
    reconnect(state, :broker_close_requested)
  end

  def handle_info({:broker_message, %Binary.CommandCloseProducer{}}, state), do: {:noreply, state}

  @impl true
  def terminate(_reason, nil) do
    :ok
  end

  def terminate(reason, state) do
    if state.batch_enabled and not Enum.empty?(state.batch) do
      Enum.each(state.batch, fn {_message, from} ->
        GenServer.reply(from, {:error, :producer_terminated})
      end)
    end

    # CloseProducer is sent by the broker's DOWN handler
    Logger.debug("Producer #{inspect(state.producer_name)} terminating: #{inspect(reason)}")

    metadata = %{
      topic: state.topic,
      producer_name: state.producer_name,
      reason: reason
    }

    :telemetry.span(
      [:pulsar, :producer, :closed],
      metadata,
      fn ->
        {:ok, Map.put(metadata, :success, true)}
      end
    )

    :ok
  end

  ## Private Functions

  defp await_hand_back(state) do
    Logger.debug("Segment #{state.segment} of #{state.base_topic} is sealed; waiting to hand back")
    {:noreply, state}
  end

  defp hand_back(state, router) do
    if state.send_timeout_timer, do: Process.cancel_timer(state.send_timeout_timer)
    send(router, {:handed_back, self()})

    %{
      state
      | sealed: true,
        ready: false,
        reconnecting: false,
        pending_frames: %{},
        waiting: [],
        batch: [],
        batched: 0,
        batch_bytes: 0,
        batch_started_at: nil,
        pending_messages: 0,
        send_timeout_timer: nil
    }
  end

  # Closes its producer on the sealed segment, so that no receipt arrives after it hands back.
  # The broker answers the close once its pending writes are done, and the connection forwards
  # their receipts and errors ahead of that answer. A close that times out is tried again: the
  # broker may still answer those writes. A connection that is lost takes their answers with it,
  # so what it had sent is sent again. A worker waiting to register again after a send error is
  # still registered with its connection, and closes its producer there.
  defp leave_segment(%__MODULE__{broker_pid: nil, registered_on: nil} = state), do: {:ok, collect_answers(state)}

  defp leave_segment(state) do
    broker_pid = state.broker_pid || state.registered_on

    case close_producer(broker_pid, state.producer_id) do
      {:error, :timeout} ->
        :retry

      _closed_or_disconnected ->
        Pulsar.Broker.forget_producer(broker_pid, state.producer_id)
        if state.broker_monitor, do: Process.demonitor(state.broker_monitor, [:flush])
        {:ok, collect_answers(%{state | broker_pid: nil, broker_monitor: nil, registered_on: nil})}
    end
  end

  defp close_producer(broker_pid, producer_id) do
    Pulsar.Broker.send_request(broker_pid, %Binary.CommandCloseProducer{producer_id: producer_id})
  catch
    :exit, {:timeout, _call} -> {:error, :timeout}
    :exit, _reason -> {:error, :disconnected}
  end

  defp collect_receipts(state) do
    receive do
      {:send_receipt, _receipt} = receipt ->
        {:noreply, state} = handle_info(receipt, state)
        collect_receipts(state)
    after
      0 -> state
    end
  end

  # The pending entry whose sequence ids hold this one: a batch's run from the one it is kept under,
  # one for each message it carries.
  defp entry_holding(pending_frames, sequence_id) when is_map_key(pending_frames, sequence_id), do: sequence_id

  defp entry_holding(pending_frames, sequence_id) do
    Enum.find_value(pending_frames, fn {first, {callers, _metadata, _sent_at, _frame}} ->
      if first < sequence_id and sequence_id < first + length(callers), do: first
    end)
  end

  # A send error other than the seal's answers its caller, as it would have.
  defp collect_answers(state) do
    receive do
      {kind, _answer} = answer when kind in [:send_receipt, :send_error] ->
        {:noreply, state} = handle_info(answer, state)
        collect_answers(state)
    after
      0 -> state
    end
  end

  # As after losing the connection, but a moment later, and a longer one each time the broker keeps
  # failing, so that a broker that cannot store anything is not sent the same entries again at once.
  defp reconnect_later(state, reason) do
    wait = Backoff.next(state.send_error_backoff)
    {:noreply, state, {:continue, :register_producer}} = reconnect(%{state | registered_on: state.broker_pid}, reason)
    Process.send_after(self(), :register_now, wait)
    {:noreply, %{state | send_error_backoff: wait}}
  end

  defp reconnect(state, reason) do
    Logger.info(
      "Producer #{state.producer_name} for #{state.topic} lost its broker: #{inspect(reason)}; registering again"
    )

    if state.broker_monitor, do: Process.demonitor(state.broker_monitor, [:flush])

    :telemetry.execute(
      [:pulsar, :producer, :disconnected],
      %{pending: map_size(state.pending_frames)},
      Map.put(producer_metadata(state), :reason, reason)
    )

    state = %{state | broker_pid: nil, broker_monitor: nil, ready: false, reconnecting: true}
    {:noreply, state, {:continue, :register_producer}}
  end

  # While the producer reconnects, a frame waits with the rest of its pending sends. One that
  # finds its connection going down waits the same way: the producer hears of that next, by the
  # connection's exit or its monitor, and sends it again once it has registered.
  defp transmit(%__MODULE__{reconnecting: true}, _frame), do: :ok

  defp transmit(state, frame) do
    case publish(state, frame) do
      {:error, :disconnected} -> :ok
      result -> result
    end
  end

  defp publish(state, frame) do
    Pulsar.Broker.publish_message(state.broker_pid, frame)
  catch
    # The connection exited while the call was in flight; its monitor reports it.
    :exit, _reason -> {:error, :disconnected}
  end

  # Registered again and ready to publish: what the producer is owed answers for goes out again,
  # in the order it was first taken and under the same sequence ids, so a broker with
  # deduplication recognises what it already stored. A chunk the broker acknowledged stays put.
  #
  # A send that ran out of time while the producer registered is answered as it would have been,
  # not sent. A chunk the broker stored before the connection went down is not sent again either:
  # deduplication only recognises a chunked message by its last chunk.
  # Receipts that reached it while it registered are answered first: a broker that still had its
  # producer does not say what it stored, and those sends are not ones to send again.
  defp resume(%__MODULE__{reconnecting: true, ready: true} = state) do
    state = state |> collect_receipts() |> expire_overdue() |> settle_stored_chunks()

    {state, resent} =
      state.pending_frames
      |> Enum.sort()
      |> Enum.reject(fn {_sequence_id, {_callers, metadata, _sent_at, _frame}} -> match?(%{message_id: _}, metadata) end)
      |> Enum.reduce_while({state, 0}, &resend/2)

    :telemetry.execute([:pulsar, :producer, :resent], %{count: resent}, producer_metadata(state))
    %{state | reconnecting: false}
  end

  defp resume(state), do: state

  defp expire_overdue(%__MODULE__{send_timeout: timeout} = state) when timeout in [false, nil], do: state
  defp expire_overdue(state), do: expire_due_sends(state)

  # A stored chunk counts as acknowledged, with no message id. A message stored whole is answered
  # as a send the broker discarded as already stored is. Counted in one pass, since a producer can
  # hold many chunks when it reconnects.
  defp settle_stored_chunks(state) do
    stored = state.persisted_sequence_id

    pending =
      Map.new(state.pending_frames, fn
        {sequence_id, {callers, %{uuid: _} = metadata, sent_at, frame}} when sequence_id <= stored ->
          {sequence_id, {callers, Map.put_new(metadata, :message_id, nil), sent_at, frame}}

        entry ->
          entry
      end)

    settled =
      Enum.reduce(pending, %{}, fn
        {_sequence_id, {_callers, %{uuid: uuid, message_id: _}, _sent_at, _frame}}, settled ->
          Map.update(settled, uuid, 1, &(&1 + 1))

        _entry, settled ->
          settled
      end)

    # One chunk of each message stored whole, by which the message is answered once.
    whole =
      for {sequence_id, {_callers, %{uuid: uuid, num_chunks: num_chunks}, _sent_at, _frame}} <- pending,
          Map.get(settled, uuid) == num_chunks,
          into: %{},
          do: {uuid, sequence_id}

    Enum.reduce(whole, %{state | pending_frames: pending}, fn {_uuid, sequence_id}, state ->
      {:ok, _callers, state} = resolve_send(state, sequence_id, {:ok, :deduplicated})
      state
    end)
  end

  # A connection lost again meanwhile is reported as it goes down, and the rest is sent again once
  # the producer has registered once more. A frame the new broker refuses, such as one larger than
  # it accepts, is answered with the reason and the rest go on, so that nothing behind it waits.
  defp resend({sequence_id, {_callers, _metadata, _sent_at, frame}}, {state, resent})
       when is_map_key(state.pending_frames, sequence_id) do
    case publish(state, frame) do
      :ok ->
        {:cont, {state, resent + 1}}

      {:error, :disconnected} ->
        {:halt, {state, resent}}

      {:error, reason} ->
        Logger.warning(
          "Producer #{state.producer_name} could not send sequence_id #{sequence_id} again: #{inspect(reason)}"
        )

        {:ok, _callers, state} = resolve_send(state, sequence_id, {:error, reason})
        {:cont, {state, resent}}
    end
  end

  # Answered already, as a chunk of a message another chunk of which was refused.
  defp resend(_entry, acc), do: {:cont, acc}

  # Nothing more can be sent, so everything still owed an answer is told why. The chunks of one
  # message share their caller, who is answered once.
  defp fail_pending(state, reason) do
    pending =
      for {_sequence_id, {callers, _metadata, _sent_at, _frame}} <- state.pending_frames, from <- callers, do: from

    batched = for {_message, from} <- state.batch, do: from
    waiting = for {_payload, _opts, from, _taken_at} <- Enum.reverse(state.waiting), do: from
    callers = Enum.uniq(pending) ++ batched ++ waiting

    answer(
      %{state | pending_frames: %{}, batch: [], batched: 0, batch_bytes: 0, batch_started_at: nil, waiting: []},
      callers,
      {:error, reason}
    )
  end

  defp do_flush_batch(%{batch: []} = state), do: state

  defp do_flush_batch(state) do
    new_state =
      state.batch
      |> Enum.reverse()
      |> batch_entries(builder(state))
      |> Enum.reduce(state, &publish_batch/2)

    %{new_state | batch: [], batched: 0, batch_bytes: 0, batch_started_at: nil}
  end

  # Grouping on the ordering key ahead of the partition key is the order the broker resolves a
  # sticky key in, so messages bound for one consumer stay in one entry.
  defp batch_entries(batch, :key_based), do: group_in_order(batch, &batch_key/1)

  # A segment of a scalable topic keeps each entry within one entry bucket, as PIP-486 has
  # producers do, so that the broker can dispatch a whole entry to the consumer owning its bucket.
  # Each message's key is in one bucket, so a key's messages stay in one entry, in order.
  defp batch_entries(batch, {:entry_buckets, splits}), do: group_in_order(batch, &bucket_of(splits, entry_hash(&1)))

  defp batch_entries(batch, :default), do: [batch]

  # One entry per group, in the order each group first appears, each keeping its messages' order.
  defp group_in_order(batch, group) do
    grouped = Enum.group_by(batch, group)

    batch
    |> Enum.map(group)
    |> Enum.uniq()
    |> Enum.map(&Map.fetch!(grouped, &1))
  end

  defp builder(%__MODULE__{segment: segment} = state) when is_integer(segment),
    do: {:entry_buckets, state.entry_bucket_splits}

  defp builder(state), do: state.batch_builder

  defp batch_key({message, _from}), do: message.ordering_key || message.partition_key

  # The low 16 bits of the key's Murmur3 hash, as the Java client computes it. A message without a
  # key is in the first bucket.
  defp entry_hash(message) do
    case batch_key(message) do
      nil -> 0
      key -> Hash.entry_bucket_hash(key)
    end
  end

  # The number of splits at or below the hash: the splits are the ascending start hashes of every
  # bucket after the first.
  defp bucket_of(splits, hash), do: Enum.count(splits, &(&1 <= hash))

  defp publish_batch(batch, state) do
    messages = Enum.map(batch, fn {message, _from} -> message end)
    # An entry's deadline is that of the oldest message it carries, not of the oldest the batch
    # held: a batch split by bucket gives each entry its own.
    sent_at = messages |> Enum.map(& &1.taken_at) |> Enum.min()
    callers = Enum.map(batch, fn {_message, from} -> from end)
    messages_count = length(messages)
    [first_message | _] = messages

    # A batch spends one sequence id per message it carries, so the next one starts past the
    # whole range. Advertising only the first repeats the ids consumers see and leaves the
    # broker's high-water mark short of what was handed out.
    sequence_id = state.sequence_id + 1
    highest_sequence_id = sequence_id + messages_count - 1

    command_send = %Binary.CommandSend{
      producer_id: state.producer_id,
      sequence_id: sequence_id,
      highest_sequence_id: highest_sequence_id,
      num_messages: messages_count
    }

    single_messages_payload =
      messages
      |> Enum.with_index()
      |> Enum.map(fn {msg, index} ->
        encode_single_message(msg, sequence_id + index)
      end)
      |> :erlang.iolist_to_binary()

    uncompressed_size = byte_size(single_messages_payload)

    # Key_Shared reads the sticky key off the entry rather than the messages inside it, and
    # invents one per entry when it finds none, scattering a key across consumers.
    message_metadata = %Binary.MessageMetadata{
      producer_name: state.producer_name,
      sequence_id: sequence_id,
      highest_sequence_id: highest_sequence_id,
      publish_time: System.system_time(:millisecond),
      compression: Protocol.to_compression(state.compression),
      uncompressed_size: uncompressed_size,
      num_messages_in_batch: messages_count,
      partition_key: first_message.partition_key,
      ordering_key: first_message.ordering_key,
      schema_version: state.schema_version
    }

    message_metadata = stamp_entry_hashes(message_metadata, batch, state)

    compressed_payload = maybe_compress(message_metadata, single_messages_payload, state.compression_level)

    encoded_frame = Protocol.encode_batch(command_send, message_metadata, compressed_payload)

    if too_large?(state, encoded_frame) and messages_count > 1 do
      split_batch(batch, state)
    else
      transmit_batch(encoded_frame, callers, sent_at, sequence_id, highest_sequence_id, messages_count, state)
    end
  end

  # An entry the broker would refuse, though its messages could each be published, goes as two,
  # in order, each split again if it still does not fit. Its framing, and compression, are only
  # known once it is encoded.
  defp too_large?(%__MODULE__{broker_max_message_size: limit}, frame) when is_integer(limit), do: byte_size(frame) > limit

  defp too_large?(_state, _frame), do: false

  defp split_batch(batch, state) do
    {first, second} = Enum.split(batch, div(length(batch), 2))
    state = publish_batch(first, state)
    publish_batch(second, state)
  end

  defp transmit_batch(encoded_frame, callers, sent_at, sequence_id, highest_sequence_id, messages_count, state) do
    case transmit(state, encoded_frame) do
      :ok ->
        :telemetry.execute(
          [:pulsar, :producer, :batch, :published],
          %{count: messages_count},
          Map.put(producer_metadata(state), :sequence_id, sequence_id)
        )

        # Keyed on the first id, which is the one the receipt comes back on. It keeps the time its
        # oldest message was taken, or flushing would hand every message it carries a fresh one.
        new_pending = Map.put(state.pending_frames, sequence_id, {callers, nil, sent_at, encoded_frame})

        maybe_schedule_send_timeout(%{state | sequence_id: highest_sequence_id, pending_frames: new_pending})

      # Only this entry's callers hear about it; the ones published before it are still owed
      # their receipts.
      {:error, reason} ->
        Logger.error("Failed to send batch: #{inspect(reason)}")
        answer(state, callers, {:error, reason})
    end
  end

  # The range of entry hashes an entry of a scalable topic's segment carries, for the broker to
  # dispatch it by. An entry holds one bucket, so the range lies within it. It carries no key of
  # its own: the broker dispatches it by the range, and a bucket can hold messages with different
  # keys or none, which would otherwise read as having the first message's. A partition of a
  # regular topic keeps the key, as a classic producer's entry does: a classic Key_Shared
  # consumer dispatches it by that.
  defp stamp_entry_hashes(metadata, batch, %__MODULE__{segment: segment} = state) when is_integer(segment) do
    {first, last} = batch |> Enum.map(&entry_hash/1) |> Enum.min_max()
    metadata = %{metadata | entry_hash_min: first, entry_hash_max: last}

    if Topic.segment?(state.topic), do: %{metadata | partition_key: nil, ordering_key: nil}, else: metadata
  end

  defp stamp_entry_hashes(metadata, _batch, _state), do: metadata

  # One timer, aimed at the oldest send: every send shares the timeout, so that one expires first.
  defp maybe_schedule_send_timeout(%__MODULE__{send_timeout: timeout} = state) when timeout in [false, nil], do: state

  defp maybe_schedule_send_timeout(%__MODULE__{send_timeout_timer: timer} = state) when is_reference(timer), do: state

  defp maybe_schedule_send_timeout(%__MODULE__{} = state) do
    case oldest_send(state) do
      nil ->
        state

      sent_at ->
        due_in = max(sent_at + state.send_timeout - System.monotonic_time(:millisecond), 0)
        %{state | send_timeout_timer: Process.send_after(self(), :expire_sends, due_in)}
    end
  end

  # A send its router took before the others it holds, as one a sealed segment handed back, is
  # due before the timer it finds armed.
  defp rearm_send_timeout(%__MODULE__{send_timeout_timer: timer} = state, taken_at) when is_reference(timer) do
    due_in = taken_at + state.send_timeout - now()

    case Process.read_timer(timer) do
      left when is_integer(left) and left <= due_in ->
        state

      _later_or_fired ->
        Process.cancel_timer(timer)
        maybe_schedule_send_timeout(%{state | send_timeout_timer: nil})
    end
  end

  defp rearm_send_timeout(state, _taken_at), do: state

  # A message waiting to be batched is owed an answer too, counted from when it was taken.
  defp oldest_send(%__MODULE__{} = state) do
    sent_ats = for {_sequence_id, {_callers, _metadata, sent_at, _frame}} <- state.pending_frames, do: sent_at
    taken_ats = for {_payload, _opts, _from, taken_at} <- state.waiting, do: taken_at

    Enum.min(sent_ats ++ taken_ats ++ List.wrap(state.batch_started_at), fn -> nil end)
  end

  defp expire_due_sends(%__MODULE__{} = state) do
    cutoff = System.monotonic_time(:millisecond) - state.send_timeout

    due =
      for {sequence_id, {_callers, _metadata, sent_at, _frame}} <- state.pending_frames,
          sent_at <= cutoff,
          do: sequence_id

    due
    |> Enum.sort()
    |> Enum.reduce(state, &expire_send/2)
    |> expire_due_batch(cutoff)
    |> expire_waiting(cutoff)
  end

  defp expire_waiting(state, cutoff) do
    {due, waiting} = Enum.split_with(state.waiting, fn {_payload, _opts, _from, taken_at} -> taken_at <= cutoff end)

    if due != [] do
      Logger.warning(
        "Producer #{state.producer_name} did not register within #{state.send_timeout}ms, failing #{length(due)} caller(s)"
      )
    end

    answer(%{state | waiting: waiting}, Enum.map(due, &elem(&1, 2)), {:error, :send_timeout})
  end

  # Registered for the first time: what its router gave it meanwhile goes out, in order, except
  # what has run out of time by its turn, which is answered instead of sent.
  defp release_waiting(%__MODULE__{ready: true, waiting: [_ | _] = waiting} = state) do
    waiting
    |> Enum.reverse()
    |> Enum.reduce(%{state | waiting: []}, fn {payload, opts, from, taken_at}, state ->
      state = %{state | pending_messages: state.pending_messages - 1}

      if overdue?(state, taken_at),
        do: refuse(state, from, :send_timeout),
        else: do_send(payload, opts, from, taken_at, state)
    end)
  end

  defp release_waiting(state), do: state

  defp now, do: System.monotonic_time(:millisecond)

  defp expire_due_batch(%__MODULE__{batch_started_at: nil} = state, _cutoff), do: state

  defp expire_due_batch(%__MODULE__{batch_started_at: started_at} = state, cutoff) when started_at > cutoff, do: state

  # Only the messages whose own time has run out: the rest wait for the flush.
  defp expire_due_batch(%__MODULE__{} = state, cutoff) do
    {due, waiting} = Enum.split_with(state.batch, fn {message, _from} -> message.taken_at <= cutoff end)
    callers = Enum.map(due, fn {_message, from} -> from end)
    report_batch_timeout(length(callers), state)
    started_at = waiting |> Enum.map(fn {message, _from} -> message.taken_at end) |> Enum.min(fn -> nil end)

    answer(
      %{
        state
        | batch: waiting,
          batched: length(waiting),
          batch_bytes: Enum.sum_by(waiting, fn {message, _from} -> message.size end),
          batch_started_at: started_at
      },
      callers,
      {:error, :send_timeout}
    )
  end

  defp expire_send(sequence_id, state) do
    case resolve_send(state, sequence_id, {:error, :send_timeout}) do
      {:ok, callers, new_state} ->
        report_send_timeout(length(callers), sequence_id, state)
        new_state

      # Already answered, by the chunk cascade that dropped this one.
      :error ->
        state
    end
  end

  defp report_send_timeout(count, sequence_id, state) do
    Logger.warning(
      "Broker did not acknowledge sequence_id #{sequence_id} on #{state.topic} within " <>
        "#{state.send_timeout}ms, failing #{count} caller(s)"
    )

    :telemetry.execute(
      [:pulsar, :producer, :send, :timeout],
      %{count: count},
      Map.put(producer_metadata(state), :sequence_id, sequence_id)
    )
  end

  defp report_batch_timeout(count, state) do
    Logger.warning(
      "#{count} message(s) on #{state.topic} were still waiting to be batched after " <>
        "#{state.send_timeout}ms, failing their callers"
    )

    :telemetry.execute(
      [:pulsar, :producer, :batch, :timeout],
      %{count: count},
      producer_metadata(state)
    )
  end

  defp report_deduplicated(receipt, state) do
    case resolve_send(state, receipt.sequence_id, {:ok, :deduplicated}) do
      {:ok, callers, new_state} ->
        report_discarded(receipt, length(callers), state)
        new_state

      # Answered and reported already, by the discarded chunk that dropped this one.
      :error ->
        Logger.debug("Received deduplicated receipt for untracked sequence_id #{receipt.sequence_id}")
        state
    end
  end

  defp report_discarded(receipt, count, state) do
    Logger.warning(
      "Broker discarded sequence_id #{receipt.sequence_id} on #{state.topic} as already stored " <>
        "under producer name #{state.producer_name}"
    )

    :telemetry.execute(
      [:pulsar, :producer, :message, :deduplicated],
      %{count: count},
      Map.put(producer_metadata(state), :sequence_id, receipt.sequence_id)
    )
  end

  defp chunk_of?({_sequence_id, {_callers, %{uuid: uuid}, _sent_at, _frame}}, uuid), do: true
  defp chunk_of?(_pending_send, _uuid), do: false

  defp handle_chunk_receipt(receipt, callers, chunk_metadata, {sent_at, frame}, new_pending, state) do
    uuid = chunk_metadata.uuid
    num_chunks = chunk_metadata.num_chunks

    updated_chunk_meta = Map.put(chunk_metadata, :message_id, receipt.message_id)
    updated_pending = Map.put(new_pending, receipt.sequence_id, {callers, updated_chunk_meta, sent_at, frame})

    chunks_with_receipts =
      Enum.filter(updated_pending, fn {_seq_id, {_callers, meta, _sent_at, _frame}} ->
        match?(%{uuid: ^uuid, message_id: _}, meta)
      end)

    if length(chunks_with_receipts) == num_chunks do
      complete_chunked_message(callers, uuid, num_chunks, chunks_with_receipts, updated_pending, state)
    else
      %{state | pending_frames: updated_pending}
    end
  end

  defp complete_chunked_message(callers, uuid, num_chunks, chunks_with_receipts, updated_pending, state) do
    sorted_chunks =
      chunks_with_receipts
      |> Enum.sort_by(fn {_seq_id, {_callers, meta, _sent_at, _frame}} -> meta.chunk_id end)
      |> Enum.map(fn {_seq_id, {_callers, meta, _sent_at, _frame}} -> meta.message_id end)

    :telemetry.execute(
      [:pulsar, :producer, :chunk, :complete],
      %{num_chunks: num_chunks},
      Map.put(producer_metadata(state), :uuid, uuid)
    )

    state = answer(state, callers, {:ok, chunked_message_id(sorted_chunks, uuid, num_chunks)})

    chunk_seq_ids = Enum.map(chunks_with_receipts, fn {seq_id, _} -> seq_id end)

    final_pending =
      updated_pending
      |> Enum.reject(fn {seq_id, _} -> seq_id in chunk_seq_ids end)
      |> Map.new()

    %{state | pending_frames: final_pending}
  end

  # A chunk the broker had stored before a reconnection was never acknowledged with a message id,
  # so a message it belongs to is answered as one the broker discarded as already stored.
  defp chunked_message_id(message_ids, uuid, num_chunks) do
    if Enum.any?(message_ids, &is_nil/1) do
      :deduplicated
    else
      %{
        first_chunk_message_id: List.first(message_ids),
        last_chunk_message_id: List.last(message_ids),
        uuid: uuid,
        num_chunks: num_chunks
      }
    end
  end

  defp register_with_broker(state, broker_pid) do
    start_metadata = %{
      topic: state.topic,
      producer_name: state.producer_name
    }

    :telemetry.span(
      [:pulsar, :producer, :opened],
      start_metadata,
      fn ->
        result =
          with :ok <- Pulsar.Broker.register_producer(broker_pid, state.producer_id, self()),
               {:ok, response} <- create_producer(broker_pid, state) do
            keep_epoch(state, response.topic_epoch)

            state =
              state
              |> Map.put(:broker_pid, broker_pid)
              |> Map.put(:producer_name, response.producer_name)
              |> Map.put(:registration_request_id, response.request_id)
              |> Map.put(:ready, Map.get(response, :producer_ready, true))
              # A producer the broker still had is answered without its epoch.
              |> Map.put(:topic_epoch, response.topic_epoch || state.topic_epoch)
              |> Map.put(:registered_on, nil)
              |> Map.put(:schema_version, response.schema_version)
              |> Map.put(:broker_max_message_size, broker_max_message_size(broker_pid))
              |> Map.put(:sequence_id, max(state.sequence_id, response.last_sequence_id))
              |> Map.put(:persisted_sequence_id, response.last_sequence_id || -1)

            {:ok, state}
          end

        stop_metadata_extra =
          case result do
            {:ok, state} ->
              %{success: true, producer_name: state.producer_name}

            {:error, {:ProducerFenced, _msg}} ->
              %{
                success: false,
                error: :producer_fenced,
                producer_id: state.producer_id,
                access_mode: state.access_mode,
                topic: state.topic
              }

            {:error, reason} ->
              %{
                success: false,
                error: reason,
                producer_id: state.producer_id,
                access_mode: state.access_mode,
                topic: state.topic
              }
          end

        stop_metadata = Map.merge(start_metadata, stop_metadata_extra)
        {result, stop_metadata}
      end
    )
  end

  # Shared by every event this producer emits, so they all group the same way.
  defp producer_metadata(state) do
    %{
      topic: state.topic,
      base_topic: state.base_topic,
      partition: state.partition,
      producer_id: state.producer_id,
      producer_name: state.producer_name
    }
  end

  defp broker_max_message_size(broker_pid) do
    case Pulsar.Broker.get_max_message_size(broker_pid) do
      size when is_integer(size) and size > 0 -> size
      _ -> nil
    end
  end

  defp create_producer(broker_pid, state) do
    producer_name = if state.producer_name, do: to_string(state.producer_name)

    producer_command = %Binary.CommandProducer{
      topic: state.topic,
      producer_id: state.producer_id,
      producer_name: producer_name,
      producer_access_mode: Protocol.to_producer_access_mode(state.access_mode),
      topic_epoch: state.topic_epoch,
      schema: Schema.to_binary(state.schema),
      metadata: if(is_integer(state.segment), do: Protocol.managed_metadata(state.topic), else: [])
    }

    # An unanswered create may still complete on the server, which answers the next one for the
    # same producer id without the topic epoch, and holds the topic meanwhile. It is closed, as
    # the worker's exit would close it, so that the next attempt creates the producer anew.
    case send_create(broker_pid, producer_command) do
      {:error, :timeout} = timeout ->
        Pulsar.Broker.close_producer(broker_pid, state.producer_id)
        timeout

      result ->
        result
    end
  end

  defp send_create(broker_pid, command) do
    Pulsar.Broker.send_request(broker_pid, command)
  catch
    :exit, {:timeout, _call} -> {:error, :timeout}
  end

  defp maybe_compress(%Binary.MessageMetadata{compression: :NONE}, payload, _level) do
    payload
  end

  defp maybe_compress(%Binary.MessageMetadata{compression: :ZLIB}, compressed_payload, _level) do
    :zlib.compress(compressed_payload)
  end

  defp maybe_compress(%Binary.MessageMetadata{compression: :LZ4}, compressed_payload, _level) do
    NimbleLZ4.compress(compressed_payload)
  end

  # OTP 28 cannot compress empty input. This is a complete empty zstd frame.
  defp maybe_compress(%Binary.MessageMetadata{compression: :ZSTD}, <<>>, _level),
    do: <<0xFD2FB528::little-32, 0x20, 0, 1::little-24>>

  defp maybe_compress(%Binary.MessageMetadata{compression: :ZSTD}, compressed_payload, level) do
    compressed_payload |> :zstd.compress(%{compressionLevel: level}) |> IO.iodata_to_binary()
  end

  defp maybe_compress(%Binary.MessageMetadata{compression: :SNAPPY}, compressed_payload, _level) do
    {:ok, payload} = :snappyer.compress(compressed_payload)
    payload
  end

  defp encode_single_message(msg, sequence_id) do
    payload = msg.payload

    single_metadata = %Binary.SingleMessageMetadata{
      payload_size: byte_size(payload),
      partition_key: Map.get(msg, :partition_key),
      ordering_key: Map.get(msg, :ordering_key),
      properties: Protocol.to_key_value_list(Map.get(msg, :properties)),
      event_time: to_timestamp(Map.get(msg, :event_time)),
      sequence_id: sequence_id
    }

    encoded_metadata = Binary.SingleMessageMetadata.encode(single_metadata)
    metadata_size = byte_size(encoded_metadata)

    <<metadata_size::32, encoded_metadata::binary, payload::binary>>
  end

  defp to_timestamp(%DateTime{} = dt), do: DateTime.to_unix(dt, :millisecond)
  defp to_timestamp(ms), do: ms

  # Pulsar.Producer has turned a :deliver_after into a :deliver_at_time already.
  defp delayed?(opts), do: not is_nil(Keyword.get(opts, :deliver_at_time))

  defp deliver_at_time(opts), do: opts |> Keyword.get(:deliver_at_time) |> to_timestamp()

  defp emit_message_sent(%{uuid: uuid, chunk_id: chunk_id} = _chunk_metadata, chunk_payload, sequence_id, state) do
    :telemetry.execute(
      [:pulsar, :producer, :chunk, :sent],
      %{chunk_id: chunk_id, chunk_size: byte_size(chunk_payload)},
      Map.merge(producer_metadata(state), %{uuid: uuid, sequence_id: sequence_id})
    )
  end

  defp emit_message_sent(_chunk_metadata, _chunk_payload, sequence_id, state) do
    :telemetry.execute(
      [:pulsar, :producer, :message, :published],
      %{count: 1},
      Map.put(producer_metadata(state), :sequence_id, sequence_id)
    )
  end

  defp apply_chunk_metadata(base_metadata, sequence_id, nil) do
    %{base_metadata | sequence_id: sequence_id}
  end

  defp apply_chunk_metadata(base_metadata, sequence_id, chunk_metadata) do
    %{uuid: uuid, chunk_id: chunk_id, num_chunks: num_chunks, total_chunk_msg_size: total} = chunk_metadata

    %{
      base_metadata
      | sequence_id: sequence_id,
        uuid: uuid,
        chunk_id: chunk_id,
        num_chunks_from_msg: num_chunks,
        total_chunk_msg_size: total
    }
  end

  defp build_message_metadata(payload, opts, state) do
    %Binary.MessageMetadata{
      producer_name: state.producer_name,
      # Replaced per chunk, but not left nil: the budget below encodes this to measure it,
      # and proto2 rejects a nil on a required field.
      sequence_id: 0,
      publish_time: System.system_time(:millisecond),
      uncompressed_size: byte_size(payload),
      compression: Protocol.to_compression(state.compression),
      partition_key: Keyword.get(opts, :partition_key),
      ordering_key: Keyword.get(opts, :ordering_key),
      properties: Protocol.to_key_value_list(Keyword.get(opts, :properties)),
      event_time: to_timestamp(Keyword.get(opts, :event_time)),
      deliver_at_time: deliver_at_time(opts),
      schema_version: state.schema_version
    }
  end

  defp maybe_chunk(payload, base_metadata, %{chunking_enabled: true} = state) do
    payload_size = byte_size(payload)

    case chunk_payload_budget(base_metadata, payload_size, state) do
      # The metadata on its own fills the broker's limit, and smaller chunks would only
      # repeat it, so no split can rescue this message.
      chunk_size when chunk_size < 1 ->
        {:error, :metadata_too_large}

      chunk_size when payload_size > chunk_size ->
        {:ok, split_into_chunks(payload, payload_size, chunk_size, state)}

      _ ->
        {:ok, [{payload, nil}]}
    end
  end

  defp maybe_chunk(payload, _base_metadata, _state), do: {:ok, [{payload, nil}]}

  defp split_into_chunks(payload, payload_size, chunk_size, state) do
    uuid = Uniq.UUID.uuid4()
    num_chunks = div(payload_size + chunk_size - 1, chunk_size)

    Logger.debug("Chunking message: #{payload_size} bytes into #{num_chunks} chunks (max: #{chunk_size} bytes each)")

    :telemetry.execute(
      [:pulsar, :producer, :chunk, :start],
      %{total_size: payload_size, num_chunks: num_chunks, chunk_size: chunk_size},
      Map.put(producer_metadata(state), :uuid, uuid)
    )

    Enum.map(0..(num_chunks - 1), fn chunk_id ->
      offset = chunk_id * chunk_size
      chunk_data = binary_part(payload, offset, min(payload_size - offset, chunk_size))

      chunk_metadata = %{
        uuid: uuid,
        chunk_id: chunk_id,
        num_chunks: num_chunks,
        total_chunk_msg_size: payload_size
      }

      {chunk_data, chunk_metadata}
    end)
  end

  # The broker's limit covers the metadata each chunk repeats as well as its payload.
  # :max_message_size counts payload bytes only, so the deduction applies to the broker's
  # limit alone.
  defp chunk_payload_budget(base_metadata, total_size, state) do
    case state.broker_max_message_size do
      broker_limit when is_integer(broker_limit) and broker_limit > 0 ->
        metadata = %{
          base_metadata
          | uuid: @uuid_placeholder,
            chunk_id: 0,
            num_chunks_from_msg: 0,
            total_chunk_msg_size: total_size
        }

        overhead = byte_size(Binary.MessageMetadata.encode(metadata)) + @chunk_framing_overhead
        min(state.max_message_size, broker_limit - overhead)

      _ ->
        state.max_message_size
    end
  end

  defp build_schema(nil), do: nil

  defp build_schema(opts) when is_list(opts) do
    case Schema.new(opts) do
      {:ok, schema} -> schema
      {:error, reason} -> raise ArgumentError, "invalid schema: #{inspect(reason)}"
    end
  end
end
