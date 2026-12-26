defmodule Pulsar.Topology.Root do
  @moduledoc false

  # The stable root of one consumer or producer, and the operations that change the tree below
  # it. Reading that tree is Pulsar.Topology's job.

  @behaviour Supervisor

  alias Pulsar.Client
  alias Pulsar.Producer.Router
  alias Pulsar.Topic
  alias Pulsar.Topology.Controller
  alias Pulsar.Topology.Routes

  require Logger

  def child_spec(module, id, opts) do
    %{
      id: {module, id},
      start: {module, :start_link, [opts]},
      restart: :permanent,
      type: :supervisor
    }
  end

  @spec start_link(module(), keyword(), :consumers | :producers, keyword()) ::
          Supervisor.on_start()
  def start_link(worker, start_opts, kind, opts) when kind in [:consumers, :producers] do
    start_link(worker, start_opts, kind, opts, [])
  end

  # The fifth argument is an internal seam for exercising discovery without a broker.
  @spec start_link(module(), keyword(), :consumers | :producers, keyword(), keyword()) ::
          Supervisor.on_start()
  def start_link(worker, start_opts, kind, opts, controller_opts) when kind in [:consumers, :producers] do
    config = %{worker: worker, kind: kind, opts: opts}

    Supervisor.start_link(__MODULE__, {config, controller_opts}, start_opts)
  end

  @impl true
  def init({config, controller_opts}) do
    :proc_lib.set_label({__MODULE__, config.kind})
    {config, companions} = config |> attach_routes() |> attach_companions()
    %{worker: worker, opts: opts} = config
    topic = Keyword.fetch!(opts, :topic)
    client = Keyword.fetch!(opts, :client)

    Logger.debug("Starting #{inspect(worker)} topology for topic #{topic}")

    controller =
      {self(), config, controller_opts}
      |> Controller.child_spec()
      |> Map.put(:id, {Controller, config.kind, topic})

    # Before the controller, so a worker never observes the tree without them. They resolve
    # their own brokers, so none delays this root coming up.
    children = companions ++ router_child(config) ++ [controller]

    Supervisor.init(children, [strategy: :one_for_one] ++ Client.restart_intensity(client, :resource))
  end

  defp attach_routes(%{kind: :producers} = config), do: Map.put(config, :routes, Routes.new())

  defp attach_routes(config) do
    Routes.none()
    config
  end

  defp attach_companions(config) do
    case Keyword.pop(config.opts, :companions) do
      {nil, opts} ->
        {%{config | opts: opts}, []}

      {attach, opts} ->
        {opts, specs} = attach.(opts)
        {%{config | opts: opts}, specs}
    end
  end

  defp router_child(%{kind: :producers, opts: opts, routes: routes}) do
    if opts[:producer_type] == :scalable, do: [Routes.child_spec({Router, opts}, routes, :router)], else: []
  end

  defp router_child(_config), do: []

  @spec reconcile(pid(), non_neg_integer(), map()) ::
          {:ok, %{partition_count: non_neg_integer(), added_partitions: [non_neg_integer()]}}
          | {:error, term()}
  def reconcile(root, desired, config) when is_integer(desired) and desired >= 0 do
    children = Supervisor.which_children(root)

    case reconcile_children(root, children, desired, config) do
      {:ok, partition_count, added_partitions} ->
        put_partitions(config, desired)
        {:ok, %{partition_count: partition_count, added_partitions: added_partitions}}

      {:error, _reason} = error ->
        error
    end
  end

  # A non-partitioned topic counts zero partitions, and has one worker.
  defp put_partitions(%{routes: routes, opts: opts}, desired),
    do: Routes.put_partitions(routes, max(desired, 1), opts[:hashing_scheme])

  defp put_partitions(_consumer, _desired), do: :ok

  defp reconcile_children(root, children, desired, config) do
    topic? = Enum.any?(children, &match?({{:topic, :non_partitioned}, _, :supervisor, _}, &1))

    partitions =
      Enum.flat_map(children, fn
        {{:partition, index}, _pid, :supervisor, _modules} -> [index]
        _child -> []
      end)

    reconcile_shape(topology_shape(topic?, partitions), root, desired, config)
  end

  defp topology_shape(true, partitions) do
    if partitions == [], do: :non_partitioned, else: :inconsistent
  end

  defp topology_shape(false, partitions) do
    if partitions == [], do: :empty, else: {:partitioned, partitions}
  end

  defp reconcile_shape(:non_partitioned, _root, 0, _config), do: {:ok, 0, []}

  defp reconcile_shape(:non_partitioned, _root, desired, _config) do
    {:error, {:incompatible_topology, :non_partitioned, desired}}
  end

  defp reconcile_shape(:inconsistent, _root, _desired, _config) do
    {:error, :inconsistent_topology}
  end

  defp reconcile_shape({:partitioned, partitions}, _root, 0, _config) do
    {:ok, partition_width(partitions), []}
  end

  defp reconcile_shape({:partitioned, partitions}, root, desired, config) do
    with {:ok, added_partitions} <- add_missing_partitions(root, desired, partitions, config) do
      {:ok, max(desired, partition_width(partitions)), added_partitions}
    end
  end

  defp reconcile_shape(:empty, root, 0, config) do
    with :ok <- start_partition(root, topic_child_spec(config)), do: {:ok, 0, [0]}
  end

  defp reconcile_shape(:empty, root, desired, config) do
    with {:ok, added_partitions} <- add_missing_partitions(root, desired, [], config) do
      {:ok, desired, added_partitions}
    end
  end

  @typep segment_outcome :: %{
           segment_count: non_neg_integer(),
           added_segments: [non_neg_integer()],
           removed_segments: [non_neg_integer()]
         }

  @spec reconcile_segments(
          pid(),
          [%{id: non_neg_integer(), created_at: non_neg_integer(), topic: String.t()}],
          map()
        ) ::
          {:ok, segment_outcome()} | {:error, term()}
  def reconcile_segments(root, segments, config) do
    # A segment is its id and when it was created: a topic deleted and created again numbers its
    # segments from zero, so an id can come back as another segment.
    existing = root |> layout_segments() |> Map.keys() |> MapSet.new()

    wanted = MapSet.new(segments, &{&1.id, &1.created_at})
    leaving = MapSet.difference(existing, wanted)
    latches = seek_latches(root, leaving)
    removed = remove_segments(root, leaving)

    new =
      segments
      |> Enum.reject(&MapSet.member?(existing, {&1.id, &1.created_at}))
      |> Enum.map(&Map.put(&1, :seek_latch, latches[&1.topic]))

    with {:ok, added} <- add_segments(root, new, config) do
      {:ok, %{segment_count: MapSet.size(wanted), added_segments: added, removed_segments: removed}}
    end
  end

  def stream_segments(root) do
    for {{:segment, id, {:stream, topic, ranges}} = child_id, supervisor, :supervisor, _} <-
          Supervisor.which_children(root),
        into: %{} do
      {{id, topic, ranges}, {child_id, supervisor}}
    end
  end

  # The segments of a queue consumer or a producer, by id and creation time, which follow the
  # topic's layout. A stream consumer's follow its assignment instead: see stream_segments/1.
  def layout_segments(root) do
    for {{:segment, id, created_at} = child_id, supervisor, :supervisor, _} when is_integer(created_at) <-
          Supervisor.which_children(root),
        into: %{} do
      {{id, created_at}, {child_id, supervisor}}
    end
  end

  # The seek latches of the legacy segments leaving the tree, by the regular topic each wraps. A
  # migration seals a legacy segment, which starts it under another child id on the same topic:
  # it has been sought already, and its new worker must not seek again. A segment:// topic that
  # comes back is a scalable topic created again, which is sought anew.
  defp seek_latches(root, segments) do
    for {id, created_at} <- segments,
        {:ok, spec} = :supervisor.get_childspec(root, {:segment, id, created_at}),
        %{start: {Supervisor, :start_link, [[{_worker, opts}], _supervisor_opts]}} = spec,
        latch = opts[:seek_latch],
        latch != nil and not Topic.segment?(opts[:topic]),
        into: %{},
        do: {opts[:topic], latch}
  end

  def remove_segment(root, child_id) do
    :ok = Supervisor.terminate_child(root, child_id)
    :ok = Supervisor.delete_child(root, child_id)
  end

  # A segment leaves the layout once the broker has garbage collected it, so its worker has
  # nothing left to read. Deleting the child spec as well keeps a stopped segment from reading as
  # accounted for after it is gone. The controller is the only process changing the tree, so both
  # calls find the child.
  defp remove_segments(root, segments) do
    for {id, created_at} <- segments do
      :ok = remove_segment(root, {:segment, id, created_at})
      id
    end
  end

  def add_segments(root, segments, config) do
    Enum.reduce_while(segments, {:ok, []}, fn segment, {:ok, added} ->
      case start_partition(root, segment_child_spec(segment, config)) do
        :ok -> {:cont, {:ok, [segment.id | added]}}
        {:error, reason} -> {:halt, {:error, {:segment_start_failed, segment.id, reason}}}
      end
    end)
  end

  defp partition_width(partitions), do: Enum.max(partitions) + 1

  defp add_missing_partitions(root, desired, existing, config) do
    missing = Enum.reject(0..(desired - 1), &(&1 in existing))

    Enum.reduce_while(missing, {:ok, missing}, fn index, added ->
      case start_partition(root, partition_child_spec(index, config)) do
        :ok -> {:cont, added}
        {:error, reason} -> {:halt, {:error, {:partition_start_failed, index, reason}}}
      end
    end)
  end

  defp start_partition(root, child_spec) do
    case Supervisor.start_child(root, child_spec) do
      {:ok, _pid} -> :ok
      {:ok, _pid, _info} -> :ok
      {:error, {:already_started, _pid}} -> :ok
      # A spec that is present but not running is a partition that was stopped on purpose. It is
      # accounted for, exactly as an :undefined child is, so reconciliation leaves it alone.
      {:error, :already_present} -> :ok
      {:error, reason} -> {:error, reason}
    end
  end

  # Both topics, so a callback can tell which partition it handles without reading the tree.
  defp topic_child_spec(%{opts: opts} = config) do
    topic_opts = Keyword.merge(opts, base_topic: Keyword.fetch!(opts, :topic), partition: nil)

    partition_supervisor_spec({:topic, :non_partitioned}, config, topic_opts)
  end

  defp partition_child_spec(partition_index, %{opts: opts} = config) do
    base_topic = Keyword.fetch!(opts, :topic)

    partition_opts =
      Keyword.merge(opts,
        topic: Topic.partition(base_topic, partition_index),
        base_topic: base_topic,
        partition: partition_index,
        name: Topic.partition(Keyword.fetch!(opts, :name), partition_index)
      )

    partition_supervisor_spec({:partition, partition_index}, config, partition_opts)
  end

  # A segment is consumed like a partition: its worker subscribes to the topic backing it, and
  # learns which segment it is so that the segment's lifecycle stays out of the callback. The
  # broker creates segment topics; one a worker created after the broker deleted it would hide
  # that its messages are gone.
  defp segment_child_spec(%{id: id, topic: topic, bucket_ranges: ranges}, %{opts: opts} = config) do
    child_id = {:segment, id, {:stream, topic, ranges}}

    opts =
      opts
      |> segment_options(id, topic)
      |> Keyword.merge(
        bucket_ranges: ranges,
        subscription_type: if(ranges == [], do: :exclusive, else: :key_shared),
        ack_type: if(ranges == [], do: :cumulative, else: :individual)
      )

    partition_supervisor_spec(child_id, config, opts)
  end

  # A producer's segment batches by the entry buckets its layout gives it, which never change: a
  # segment that rebuckets is replaced by a new one.
  defp segment_child_spec(%{id: id, created_at: created_at, topic: topic} = segment, %{kind: :producers} = config) do
    opts = config.opts |> segment_options(id, topic) |> Keyword.put(:entry_bucket_splits, segment.entry_bucket_splits)
    partition_supervisor_spec({:segment, id, created_at}, config, opts)
  end

  # A queue consumer of a regular topic reads each of its partitions as an active legacy segment,
  # as a classic consumer would: it may create the topic, and waits for it if it is missing. A
  # migration seals the segment and starts its worker again, which then never creates the topic:
  # the broker deletes it once it is drained. See Pulsar.Topology.Controller.segments/3.
  defp segment_child_spec(%{id: id, created_at: created_at, topic: topic} = segment, %{opts: opts} = config) do
    regular? = segment[:active?] == true and not Topic.segment?(topic)

    opts =
      opts
      |> segment_options(id, topic)
      |> Keyword.merge(
        regular_topic?: regular?,
        force_create_topic: regular? and Keyword.get(opts, :force_create_topic, true)
      )
      |> put_kept_latch(segment[:seek_latch])

    partition_supervisor_spec({:segment, id, created_at}, config, opts)
  end

  defp segment_options(opts, id, topic) do
    Keyword.merge(opts,
      topic: topic,
      base_topic: Keyword.fetch!(opts, :topic),
      partition: nil,
      segment: id,
      force_create_topic: false,
      name: Topic.segment_name(Keyword.fetch!(opts, :name), id)
    )
  end

  # A supervisor of its own gives each partition its own restart budget, so a broker dropping
  # every worker at once costs each partition one restart rather than exhausting the root's.
  defp partition_supervisor_spec(id, config, opts) do
    client = Keyword.fetch!(opts, :client)

    # Allocated once per child specification, so restarts at either level keep the pool slot.
    connection_slot = Client.allocate_connection_slot(client)

    # The broker deduplicates by producer name and orders failover consumers by consumer name, so
    # the worker keeps the name it had when a partition could hold several.
    worker_opts =
      opts
      |> Keyword.merge(connection_slot: connection_slot, name: "#{Keyword.fetch!(opts, :name)}-1")
      |> put_seek_latch()
      |> put_kept_epoch(config.kind)

    supervisor_opts = [strategy: :one_for_one] ++ Client.restart_intensity(client, :worker)

    %{
      id: id,
      start: {Supervisor, :start_link, [[worker_child(id, config, worker_opts)], supervisor_opts]},
      restart: :permanent,
      type: :supervisor
    }
  end

  # A scalable producer's segments are reached through its router.
  defp worker_child({:partition, index}, %{routes: routes, worker: worker}, opts),
    do: Routes.child_spec({worker, opts}, routes, index)

  defp worker_child({:topic, :non_partitioned}, %{routes: routes, worker: worker}, opts),
    do: Routes.child_spec({worker, opts}, routes, 0)

  defp worker_child(_id, %{worker: worker}, opts), do: {worker, opts}

  # A producer's topic epoch lives as long as the child specification, so a restarted worker asks
  # with its predecessor's, or stays fenced off, while a producer started again asks as a new one.
  defp put_kept_epoch(opts, :producers), do: Keyword.put(opts, :kept_epoch, :atomics.new(1, []))
  defp put_kept_epoch(opts, :consumers), do: opts

  defp put_kept_latch(opts, nil), do: opts
  defp put_kept_latch(opts, latch), do: Keyword.put(opts, :seek_latch, latch)

  # A durable subscription is sought once: the latch lives as long as the child specification, so
  # a restarted worker skips the seek. A non-durable one goes with its worker, so is sought anew.
  defp put_seek_latch(opts) do
    seeks? = Keyword.get(opts, :start_message_id) || Keyword.get(opts, :start_timestamp)

    if seeks? && Keyword.get(opts, :durable, true),
      do: Keyword.put_new_lazy(opts, :seek_latch, fn -> :atomics.new(1, []) end),
      else: opts
  end
end
