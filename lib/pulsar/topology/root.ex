defmodule Pulsar.Topology.Root do
  @moduledoc false

  # The stable root of one consumer or producer, and the operations that change the tree below
  # it. Reading that tree is Pulsar.Topology's job.

  @behaviour Supervisor

  alias Pulsar.Client
  alias Pulsar.Producer.Router
  alias Pulsar.Topic
  alias Pulsar.Topology.Controller

  require Logger

  @doc false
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
  @doc false
  @spec start_link(module(), keyword(), :consumers | :producers, keyword(), keyword()) ::
          Supervisor.on_start()
  def start_link(worker, start_opts, kind, opts, controller_opts) when kind in [:consumers, :producers] do
    config = %{worker: worker, kind: kind, opts: opts}

    Supervisor.start_link(__MODULE__, {config, controller_opts}, start_opts)
  end

  @impl true
  def init({config, controller_opts}) do
    :proc_lib.set_label({__MODULE__, config.kind})
    {config, companions} = attach_companions(config, self())
    %{worker: worker, opts: opts} = config
    topic = Keyword.fetch!(opts, :topic)
    client = Keyword.fetch!(opts, :client)

    Logger.debug("Starting #{inspect(worker)} topology for topic #{topic}")

    controller =
      {self(), config, controller_opts}
      |> Controller.child_spec()
      |> Map.put(:id, {Controller, config.kind, topic, hashing_scheme_for_config(config)})

    # Before the controller, so a worker never observes the tree without them. They resolve
    # their own brokers, so none delays this root coming up.
    children = companions ++ router_child(config) ++ [controller]

    Supervisor.init(children, [strategy: :one_for_one] ++ Client.restart_intensity(client, :resource))
  end

  # `:companions` configures this root, and is not part of what a worker is started with.
  defp attach_companions(config, root) do
    case Keyword.pop(config.opts, :companions) do
      {nil, opts} ->
        {%{config | opts: opts}, []}

      {attach, opts} ->
        {opts, specs} = attach.(opts, root)
        {%{config | opts: opts}, specs}
    end
  end

  # A producer on a scalable topic routes its sends through one process: see Pulsar.Producer.Router.
  defp router_child(%{kind: :producers, opts: opts}) do
    if Topic.scalable?(Keyword.fetch!(opts, :topic)), do: [{Router, opts}], else: []
  end

  defp router_child(_config), do: []

  # On the child id rather than in the registry, so routing reads it from the same
  # which_children the partitions come from. Producer.send/3 takes a pid without consulting the
  # registry, and start_link_unregistered/1 has no registry entry at all.
  defp hashing_scheme_for_config(%{kind: :producers, opts: opts}) do
    Keyword.get(opts, :hashing_scheme)
  end

  defp hashing_scheme_for_config(_config), do: nil

  @doc false
  @spec reconcile(pid(), non_neg_integer(), map()) ::
          {:ok, %{partition_count: non_neg_integer(), added_partitions: [non_neg_integer()]}}
          | {:error, term()}
  def reconcile(root, desired, config) when is_integer(desired) and desired >= 0 do
    children = Supervisor.which_children(root)

    case reconcile_children(root, children, desired, config) do
      {:ok, partition_count, added_partitions} ->
        {:ok, %{partition_count: partition_count, added_partitions: added_partitions}}

      {:error, _reason} = error ->
        error
    end
  catch
    :exit, reason -> {:error, reason}
  end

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

  @doc false
  @spec reconcile_segments(
          pid(),
          [%{id: non_neg_integer(), created_at: non_neg_integer(), topic: String.t()}],
          map()
        ) ::
          {:ok, segment_outcome()} | {:error, term()}
  def reconcile_segments(root, segments, config) do
    # A segment is its id and when it was created: a topic deleted and created again numbers its
    # segments from zero, so an id can come back as another segment.
    existing =
      MapSet.new(
        for {{:segment, id, created_at}, _pid, :supervisor, _modules} <- Supervisor.which_children(root),
            do: {id, created_at}
      )

    wanted = MapSet.new(segments, &{&1.id, &1.created_at})
    removed = remove_segments(root, MapSet.difference(existing, wanted))

    with {:ok, added} <-
           add_segments(root, Enum.reject(segments, &MapSet.member?(existing, {&1.id, &1.created_at})), config) do
      {:ok, %{segment_count: MapSet.size(wanted), added_segments: added, removed_segments: removed}}
    end
  catch
    :exit, reason -> {:error, reason}
  end

  @doc false
  def stream_segments(root) do
    for {{:segment, id, {:stream, topic, ranges}} = child_id, supervisor, :supervisor, _} <-
          Supervisor.which_children(root),
        into: %{} do
      {{id, topic, ranges}, {child_id, supervisor}}
    end
  end

  @doc false
  def add_stream_segments(root, segments, config), do: add_segments(root, segments, config)

  @doc false
  def producer_segments(root) do
    for {{:segment, id, {:producer, created_at}} = child_id, supervisor, :supervisor, _} <-
          Supervisor.which_children(root),
        into: %{} do
      {{id, created_at}, {child_id, supervisor}}
    end
  end

  @doc false
  def router(root) do
    Enum.find_value(Supervisor.which_children(root), :undefined, fn
      {Router, router, :worker, _modules} -> router
      _child -> nil
    end)
  end

  @doc false
  def add_producer_segments(root, segments, config), do: add_segments(root, segments, config)

  @doc false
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

  # A segment that a split or merge creates already has a cursor for the subscription, at its
  # start: the broker copies its parents' subscriptions onto it before it takes a message. Its
  # worker resumes from that cursor, so the configured position does not skip anything in it.
  defp add_segments(root, segments, config) do
    Enum.reduce_while(segments, {:ok, []}, fn segment, {:ok, added} ->
      case start_partition(root, segment_child_spec(segment, config)) do
        :ok -> {:cont, {:ok, [segment.id | added]}}
        {:error, reason} -> {:halt, {:error, {:segment_start_failed, segment.id, reason}}}
      end
    end)
  end

  defp partition_width(partitions), do: Enum.max(partitions) + 1

  defp add_missing_partitions(root, desired, existing, config) do
    0..(desired - 1)
    |> Enum.reject(&(&1 in existing))
    |> Enum.sort(:desc)
    |> Enum.reduce_while({:ok, []}, fn index, {:ok, added} ->
      case start_partition(root, partition_child_spec(index, config)) do
        :ok -> {:cont, {:ok, [index | added]}}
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
  defp topic_child_spec(%{worker: worker, opts: opts}) do
    topic_opts = Keyword.merge(opts, base_topic: Keyword.fetch!(opts, :topic), partition: nil)

    partition_supervisor_spec({:topic, :non_partitioned}, worker, topic_opts)
  end

  defp partition_child_spec(partition_index, %{worker: worker, opts: opts}) do
    base_topic = Keyword.fetch!(opts, :topic)

    partition_opts =
      Keyword.merge(opts,
        topic: Topic.partition(base_topic, partition_index),
        base_topic: base_topic,
        partition: partition_index,
        name: Topic.partition(Keyword.fetch!(opts, :name), partition_index)
      )

    partition_supervisor_spec({:partition, partition_index}, worker, partition_opts)
  end

  # A segment is consumed like a partition: its worker subscribes to the topic backing it, and
  # learns which segment it is so that the segment's lifecycle stays out of the callback. The
  # broker creates segment topics; one a worker created after the broker deleted it would hide
  # that its messages are gone.
  defp segment_child_spec(%{id: id, topic: topic, bucket_ranges: ranges}, %{worker: worker, opts: opts}) do
    child_id = {:segment, id, {:stream, topic, ranges}}

    opts =
      opts
      |> segment_options(id, topic)
      |> Keyword.merge(
        bucket_ranges: ranges,
        subscription_type: if(ranges == [], do: :exclusive, else: :key_shared),
        ack_type: if(ranges == [], do: :cumulative, else: :individual)
      )

    partition_supervisor_spec(child_id, worker, opts)
  end

  # A producer's segment batches by the entry buckets its layout gives it, which never change: a
  # segment that rebuckets is replaced by a new one.
  defp segment_child_spec(%{id: id, created_at: created_at, topic: topic} = segment, %{kind: :producers} = config) do
    opts = config.opts |> segment_options(id, topic) |> Keyword.put(:entry_bucket_splits, segment.entry_bucket_splits)
    partition_supervisor_spec({:segment, id, {:producer, created_at}}, config.worker, opts)
  end

  defp segment_child_spec(%{id: id, created_at: created_at, topic: topic}, %{worker: worker, opts: opts}) do
    partition_supervisor_spec({:segment, id, created_at}, worker, segment_options(opts, id, topic))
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
  defp partition_supervisor_spec(id, worker, opts) do
    client = Keyword.fetch!(opts, :client)

    # Allocated once per child specification, so restarts at either level keep the pool slot.
    [connection_slot] = Client.allocate_connection_slots(client, 1)

    # The broker deduplicates by producer name and orders failover consumers by consumer name, so
    # the worker keeps the name it had when a partition could hold several.
    worker_opts =
      opts
      |> Keyword.merge(connection_slot: connection_slot, name: "#{Keyword.fetch!(opts, :name)}-1")
      |> put_seek_latch()

    supervisor_opts = [strategy: :one_for_one] ++ Client.restart_intensity(client, :worker)

    %{
      id: id,
      start: {Supervisor, :start_link, [[{worker, worker_opts}], supervisor_opts]},
      restart: :permanent,
      type: :supervisor
    }
  end

  # A durable consumer seeks to its start position only the first time a worker subscribes. The
  # latch lives as long as the child specification, so restarts at either level find it set. A
  # non-durable subscription goes with its worker, and the one it subscribes again is sought anew.
  defp put_seek_latch(opts) do
    seeks? = Keyword.get(opts, :start_message_id) || Keyword.get(opts, :start_timestamp)

    if seeks? && Keyword.get(opts, :durable, true),
      do: Keyword.put(opts, :seek_latch, :atomics.new(1, [])),
      else: opts
  end
end
