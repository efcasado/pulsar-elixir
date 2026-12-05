defmodule Pulsar.Producer.Router do
  @moduledoc false

  # Routes the sends of a scalable producer to the workers of its topic's segments, as the Java
  # client's ScalableTopicProducer does. A regular topic's partitions are segments too, until it is
  # migrated: see route/2.
  #
  # Every send goes through this one process, so a send and a change of layout are never
  # concurrent: each send is routed by the layout in force when this process takes it. That is
  # what keeps a key's messages in order across a split or merge.
  #
  # The router keeps each send it forwards until the worker answers it. When the layout replaces a
  # segment, the router holds the sends for that segment's hash range, and tells its worker. The
  # worker answers what the broker stored and hands back the rest. The router then sends those
  # again, in the order it first took them, and what it held after them, to the segments that
  # replaced it.
  #
  # The topology controller tells it the layout: the active segments, with their hash ranges,
  # and every other segment still in the tree. The router tells the controller when it has
  # finished with one of those, which the controller then removes.
  #
  # A segment's worker owns a send's deadline and its pending limit, as a partition's does. The
  # router hands it the time it first took the send, so a send that moves between segments keeps
  # one deadline. The router itself only answers, and only bounds, the sends it holds.

  use GenServer

  alias Pulsar.Hash

  require Logger

  # How soon to look again for the worker of a segment whose worker is restarting.
  @resolve_retry 100

  defstruct [
    :send_timeout,
    :max_pending_messages,
    :controller,
    :timer,
    {:layout?, false},
    # Each active segment by {id, created_at}: its range, its supervisor, and its worker once
    # found, with a monitor on it. A range is the segment's hash range, or `{:partition, index}`
    # for a partition of a regular topic.
    {:segments, %{}},
    # Each sealed segment whose worker has not handed back yet, by its worker.
    {:draining, %{}},
    # The sends a worker has not answered yet, by the order in which they were first taken.
    {:relays, %{}},
    # The sends waiting for a segment, newest first.
    {:held, []},
    {:next, 0}
  ]

  def child_spec(opts) do
    %{id: __MODULE__, start: {__MODULE__, :start_link, [opts]}, restart: :permanent, type: :worker}
  end

  def start_link(opts), do: GenServer.start_link(__MODULE__, opts)

  @impl true
  def init(opts) do
    :proc_lib.set_label({__MODULE__, Keyword.fetch!(opts, :topic)})

    {:ok,
     %__MODULE__{
       send_timeout: Keyword.get(opts, :send_timeout),
       max_pending_messages: Keyword.get(opts, :max_pending_messages)
     }}
  end

  # Before its first layout there is nothing to route to, as with a producer still discovering
  # its partitions.
  # Ready once it has a layout, and a worker for each of its active segments.
  @impl true
  def handle_call(:ready?, _from, state) do
    {:reply, state.layout? and Enum.all?(state.segments, fn {_key, segment} -> is_pid(segment.worker) end), state}
  end

  @impl true
  def handle_cast({:route, _payload, _opts, from, _caller}, %__MODULE__{layout?: false} = state) do
    GenServer.reply(from, {:error, :not_ready})
    {:noreply, state}
  end

  def handle_cast({:route, payload, opts, from, caller}, state) do
    send = %{from: from, caller: caller, payload: payload, opts: opts, key: opts[:partition_key], taken_at: now()}
    {:noreply, state |> dispatch(send) |> schedule_expiry()}
  end

  @impl true
  def handle_info({:layout, controller, active, retiring}, state) do
    state = %{state | controller: controller, layout?: true}
    state = Enum.reduce(Map.drop(state.segments, Map.keys(active)), state, &retire/2)
    state = Enum.reduce(retiring, state, &drain_unknown/2)
    state = Enum.reduce(active, state, &put_segment/2)
    {:noreply, state |> release() |> schedule_expiry()}
  end

  def handle_info({{:relay, n}, reply}, %__MODULE__{relays: relays} = state) do
    case Map.pop(relays, n) do
      {nil, _relays} ->
        {:noreply, state}

      {relay, relays} ->
        GenServer.reply(relay.from, reply)
        {:noreply, %{state | relays: relays}}
    end
  end

  def handle_info({:handed_back, worker}, %__MODULE__{draining: draining} = state) when is_map_key(draining, worker) do
    {%{key: key, monitor: monitor}, draining} = Map.pop!(draining, worker)
    Process.demonitor(monitor, [:flush])
    {handed_back, relays} = take_relays(state.relays, worker)

    state = %{state | draining: draining, relays: relays}
    state = %{state | held: state.held ++ Enum.reverse(handed_back)}
    {:noreply, state |> retired(key) |> release() |> schedule_expiry()}
  end

  def handle_info({:handed_back, _worker}, state), do: {:noreply, state}

  # A worker that fails takes what it had not had acknowledged with it, as a partition's does.
  def handle_info({:DOWN, _monitor, :process, worker, reason}, %__MODULE__{draining: draining} = state)
      when is_map_key(draining, worker) do
    {%{key: key}, draining} = Map.pop!(draining, worker)
    state = fail_relays(%{state | draining: draining}, worker, reason)
    {:noreply, state |> retired(key) |> release() |> schedule_expiry()}
  end

  def handle_info({:DOWN, monitor, :process, worker, reason}, state) do
    case Enum.find(state.segments, fn {_key, segment} -> segment.monitor == monitor end) do
      {key, segment} ->
        state = fail_relays(state, worker, reason)
        segment = %{segment | worker: nil, monitor: nil}
        {:noreply, resolve(%{state | segments: Map.put(state.segments, key, segment)}, key)}

      nil ->
        {:noreply, state}
    end
  end

  def handle_info({:resolve, key}, state) do
    case state.segments do
      %{^key => %{worker: nil}} -> {:noreply, state |> resolve(key) |> release() |> schedule_expiry()}
      _resolved_or_gone -> {:noreply, state}
    end
  end

  def handle_info(:expire, state) do
    {:noreply, %{state | timer: nil} |> expire() |> schedule_expiry()}
  end

  ## Routing

  # A send goes to the active segment whose range holds its key's hash, and one without a key to
  # any active segment. It waits while that range is still being handed back, or its segment's
  # worker is restarting. Sends with the same key are routed alike at any one moment, and those
  # that wait are released in order, so a key's messages keep the order this process took them in.
  defp dispatch(state, send) do
    case route(state, send.key) do
      {:ok, worker} -> forward(state, worker, send)
      :wait -> hold(state, send)
    end
  end

  defp route(state, nil) do
    case for({_key, %{worker: worker}} when is_pid(worker) <- state.segments, do: worker) do
      [] -> :wait
      workers -> {:ok, Enum.random(workers)}
    end
  end

  # A key picks a partition of a regular topic as a classic producer's default routing does, and
  # keeps it when a producer turns scalable. The ranges the broker gives the partitions are not
  # where their keys are, so any partition may hold a key's earlier messages. The broker makes
  # them sealed segments at once when it migrates the topic, so they are never active beside
  # segments of its own, and while one is still handed back, every key waits.
  defp route(state, key) do
    hash = Hash.segment_hash(key)
    draining? = Enum.any?(state.draining, fn {_worker, %{range: range}} -> covers?(range, hash) end)

    owns? =
      if state.segments != %{} and Enum.all?(state.segments, &match?({_key, %{range: {:partition, _index}}}, &1)),
        do: &(&1 == {:partition, Hash.partition(:murmur3_32, key, map_size(state.segments))}),
        else: &covers?(&1, hash)

    segment = Enum.find_value(state.segments, fn {_key, segment} -> owns?.(segment.range) && segment end)

    case segment do
      %{worker: worker} when is_pid(worker) and not draining? -> {:ok, worker}
      _waiting -> :wait
    end
  end

  # A worker that sent to its own producer would wait for itself, as `Pulsar.Producer.send/3`
  # refuses for a partition's worker.
  defp forward(state, worker, %{caller: worker} = send) do
    GenServer.reply(send.from, {:error, :calling_self})
    state
  end

  defp forward(state, worker, send) do
    n = Map.get(send, :n, state.next)
    GenServer.cast(worker, {:send_message, send.payload, send.opts, {self(), {:relay, n}}, send.taken_at})

    relay = send |> Map.put(:n, n) |> Map.put(:worker, worker)
    %{state | relays: Map.put(state.relays, n, relay), next: max(state.next, n + 1)}
  end

  # Only a new send is refused for want of room: one handed back, or one held before and waiting
  # again, was accepted already.
  defp hold(state, send) do
    if Map.has_key?(send, :n) or Map.get(send, :held?, false) or not queue_full?(state) do
      %{state | held: [Map.put(send, :held?, true) | state.held]}
    else
      GenServer.reply(send.from, {:error, :producer_queue_full})
      state
    end
  end

  defp queue_full?(%__MODULE__{max_pending_messages: limit}) when limit in [false, nil], do: false
  defp queue_full?(state), do: length(state.held) >= state.max_pending_messages

  # What waited goes again, oldest first; a send handed back keeps its place ahead of what was
  # taken after it.
  defp release(state) do
    held = state.held |> Enum.reverse() |> Enum.sort_by(&Map.get(&1, :n, :infinity))
    Enum.reduce(held, %{state | held: []}, &dispatch(&2, &1))
  end

  ## Segments

  # A segment's supervisor can restart under the root, so each layout brings the current one.
  defp put_segment({key, {range, supervisor}}, state) do
    case state.segments do
      %{^key => segment} ->
        %{state | segments: Map.put(state.segments, key, %{segment | supervisor: supervisor})}

      _new ->
        segment = %{range: range, supervisor: supervisor, worker: nil, monitor: nil}
        resolve(%{state | segments: Map.put(state.segments, key, segment)}, key)
    end
  end

  # A worker that is restarting is looked for again shortly. One whose supervisor has gone is
  # under a new supervisor, which the controller sends with the layout it is asked for.
  defp resolve(state, key) do
    segment = Map.fetch!(state.segments, key)

    case partition_worker(segment.supervisor) do
      worker when is_pid(worker) ->
        segment = %{segment | worker: worker, monitor: Process.monitor(worker)}
        %{state | segments: Map.put(state.segments, key, segment)}

      :restarting ->
        Process.send_after(self(), {:resolve, key}, @resolve_retry)
        state

      :undefined ->
        if state.controller, do: Process.send_after(state.controller, :push_layout, @resolve_retry)
        Process.send_after(self(), {:resolve, key}, @resolve_retry)
        state
    end
  end

  # Topology reads a supervisor that has gone as one between its workers. Here the difference
  # matters: a supervisor that has gone was replaced, and the controller knows the new one.
  defp partition_worker(supervisor) when is_pid(supervisor) do
    case Supervisor.which_children(supervisor) do
      [{_id, worker, :worker, _modules}] when is_pid(worker) -> worker
      _restarting -> :restarting
    end
  catch
    :exit, _reason -> :undefined
  end

  defp partition_worker(_restarting_or_gone), do: :undefined

  # A segment the layout no longer lists as active is sealed. Its range waits until its worker
  # has handed back what it had not had acknowledged.
  defp retire({key, %{worker: nil}}, state), do: retired(%{state | segments: Map.delete(state.segments, key)}, key)

  defp retire({key, %{worker: worker, monitor: monitor, range: range}}, state) do
    send(worker, {:segment_sealed, self()})
    draining = Map.put(state.draining, worker, %{key: key, range: range, monitor: monitor})
    %{state | segments: Map.delete(state.segments, key), draining: draining}
  end

  # A segment this router never routed to, as after it restarts, still has a worker to be told,
  # so that the controller can remove it. No send waits on it.
  defp drain_unknown({key, supervisor}, state) do
    if Enum.any?(state.draining, fn {_worker, drain} -> drain.key == key end) do
      state
    else
      case partition_worker(supervisor) do
        worker when is_pid(worker) ->
          retire({key, %{worker: worker, monitor: Process.monitor(worker), range: nil}}, state)

        _restarting_or_stopped ->
          retired(state, key)
      end
    end
  end

  defp retired(state, key) do
    if state.controller, do: send(state.controller, {:segment_retired, key})
    state
  end

  defp take_relays(relays, worker) do
    {taken, kept} = Map.split_with(relays, fn {_n, relay} -> relay.worker == worker end)
    {taken |> Map.values() |> Enum.sort_by(& &1.n), kept}
  end

  defp fail_relays(state, worker, reason) do
    {failed, relays} = take_relays(state.relays, worker)
    Enum.each(failed, &GenServer.reply(&1.from, {:error, {:producer_died, reason}}))
    %{state | relays: relays}
  end

  ## Timeouts

  # A send held here is answered once its `:send_timeout` has passed since this process first took
  # it, as a worker answers one it holds.
  defp expire(%__MODULE__{send_timeout: timeout} = state) when timeout in [false, nil], do: state

  defp expire(state) do
    {expired, held} = Enum.split_with(state.held, &(now() - &1.taken_at >= state.send_timeout))

    if expired != [] do
      Logger.warning("#{length(expired)} send(s) to a scalable topic waited for a segment for #{state.send_timeout}ms")
    end

    Enum.each(expired, &GenServer.reply(&1.from, {:error, :send_timeout}))
    %{state | held: held}
  end

  # One timer, aimed at the oldest send held. A send handed back can be older than those already
  # held, so the timer moves earlier when it is.
  defp schedule_expiry(%__MODULE__{held: []} = state), do: state
  defp schedule_expiry(%__MODULE__{send_timeout: timeout} = state) when timeout in [false, nil], do: state

  defp schedule_expiry(state) do
    oldest = state.held |> Enum.map(& &1.taken_at) |> Enum.min()
    due_in = max(oldest + state.send_timeout - now(), 0)

    case state.timer && Process.read_timer(state.timer) do
      left when is_integer(left) and left <= due_in ->
        state

      _none_later_or_fired ->
        if state.timer, do: Process.cancel_timer(state.timer)
        %{state | timer: Process.send_after(self(), :expire, due_in)}
    end
  end

  ## Helpers

  defp covers?({:partition, _index}, _hash), do: true
  defp covers?({first, last}, hash), do: hash >= first and hash <= last
  defp covers?(nil, _hash), do: false

  defp now, do: System.monotonic_time(:millisecond)
end
