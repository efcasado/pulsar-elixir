defmodule Pulsar.Producer.RouterTest do
  @moduledoc false
  use ExUnit.Case, async: true

  alias Pulsar.Hash
  alias Pulsar.Producer.Router

  # Stands in for a segment's worker: it tells the test what it is sent.
  defmodule Worker do
    @moduledoc false
    use GenServer

    def start_link(test), do: GenServer.start_link(__MODULE__, test)

    @impl true
    def init(test), do: {:ok, test}

    @impl true
    def handle_cast({:send_message, payload, opts, from, taken_at}, test) do
      send(test, {:sent, self(), payload, from})
      send(test, {:sent_with, payload, opts, taken_at})
      {:noreply, test}
    end

    @impl true
    def handle_info({:segment_sealed, router}, test) do
      send(test, {:sealed, self(), router})
      {:noreply, test}
    end
  end

  # Hashes in either half of the range.
  @low "key-5"
  @high "key-1"
  @whole {0, 0xFFFF}
  @lower {0, 0x7FFF}
  @upper {0x8000, 0xFFFF}

  setup do
    assert Hash.segment_hash(@low) <= 0x7FFF and Hash.segment_hash(@high) > 0x7FFF
    %{router: start_supervised!({Router, topic: "topic://public/default/router", send_timeout: 30_000})}
  end

  test "answers a send before it knows the layout as not ready", ctx do
    ref = send_message(ctx.router, "early", @low)
    assert_receive {^ref, {:error, :not_ready}}
  end

  test "sends a key to the segment that holds its hash, and relays the answer", ctx do
    {low, _} = segment()
    {high, _} = segment()
    layout(ctx.router, %{{0, 1} => {@lower, low}, {1, 1} => {@upper, high}})
    low_worker = worker(low)

    ref = send_message(ctx.router, "low", @low)
    assert_receive {:sent, ^low_worker, "low", from}
    GenServer.reply(from, {:ok, :stored})
    assert_receive {^ref, {:ok, :stored}}

    high_worker = worker(high)
    send_message(ctx.router, "high", @high)
    assert_receive {:sent, ^high_worker, "high", _from}
  end

  test "sends a message without a key to an active segment", ctx do
    {supervisor, worker} = segment()
    layout(ctx.router, %{{0, 1} => {@whole, supervisor}})

    send_message(ctx.router, "keyless", nil)
    assert_receive {:sent, ^worker, "keyless", _from}
  end

  describe "a split" do
    setup ctx do
      {parent, parent_worker} = segment()
      layout(ctx.router, %{{0, 1} => {@whole, parent}})
      %{parent: parent, parent_worker: parent_worker}
    end

    test "sends again, in order, what the sealed segment hands back, then what came meanwhile", ctx do
      first = send_message(ctx.router, "first", @low)
      stored = send_message(ctx.router, "stored", @low)
      assert_receive {:sent, _parent, "first", _from}
      assert_receive {:sent, _parent, "stored", stored_from}

      {low, low_worker} = segment()
      {high, _high_worker} = segment()
      layout(ctx.router, %{{1, 2} => {@lower, low}, {2, 2} => {@upper, high}}, %{{0, 1} => ctx.parent})
      parent_worker = ctx.parent_worker
      assert_receive {:sealed, ^parent_worker, router}

      # Held: the parent may still hold an earlier message with this key.
      later = send_message(ctx.router, "later", @low)
      assert held(ctx.router) == ["later"]

      # What the broker stored is answered before the parent hands back the rest.
      GenServer.reply(stored_from, {:ok, :stored})
      send(router, {:handed_back, parent_worker})

      assert_receive {:sent, ^low_worker, "first", first_from}
      assert_receive {:sent, ^low_worker, "later", _later_from}
      refute_received {:sent, _worker, "stored", _from}
      assert_receive {^stored, {:ok, :stored}}
      assert_receive {:segment_retired, {0, 1}}

      GenServer.reply(first_from, {:ok, :resent})
      assert_receive {^first, {:ok, :resent}}
      refute_received {^later, _reply}
    end

    test "sends what it hands back to the successor with the delivery time it was taken with", ctx do
      opts = [partition_key: @low, deliver_at_time: 1_234]
      GenServer.cast(ctx.router, {:route, "delayed", opts, {self(), make_ref()}, self()})
      assert_receive {:sent_with, "delayed", ^opts, _taken_at}

      {low, low_worker} = segment()
      {high, _high_worker} = segment()
      layout(ctx.router, %{{1, 2} => {@lower, low}, {2, 2} => {@upper, high}}, %{{0, 1} => ctx.parent})
      parent_worker = ctx.parent_worker
      assert_receive {:sealed, ^parent_worker, router}
      send(router, {:handed_back, parent_worker})

      assert_receive {:sent, ^low_worker, "delayed", _from}
      assert_receive {:sent_with, "delayed", ^opts, _taken_at}
    end

    test "does not hold a key whose range is not being handed back", ctx do
      {low, _low_worker} = segment()
      {high, high_worker} = segment()
      layout(ctx.router, %{{1, 2} => {@lower, low}, {2, 2} => {@upper, high}}, %{{0, 1} => ctx.parent})

      # The parent covered every hash, so this waits too.
      send_message(ctx.router, "high", @high)
      assert held(ctx.router) == ["high"]

      send(ctx.router, {:handed_back, ctx.parent_worker})
      assert_receive {:sent, ^high_worker, "high", _from}
    end

    test "fails what a sealed segment had, if its worker goes down before handing back", ctx do
      ref = send_message(ctx.router, "lost", @low)
      assert_receive {:sent, _parent, "lost", _from}

      {low, _low_worker} = segment()
      {high, _high_worker} = segment()
      layout(ctx.router, %{{1, 2} => {@lower, low}, {2, 2} => {@upper, high}}, %{{0, 1} => ctx.parent})
      assert_receive {:sealed, _parent, _router}

      Process.exit(ctx.parent_worker, :kill)
      assert_receive {^ref, {:error, {:producer_died, :killed}}}
      assert_receive {:segment_retired, {0, 1}}
    end
  end

  describe "a regular topic" do
    setup ctx do
      partitions = for index <- 0..2, do: {index, segment()}

      layout(
        ctx.router,
        Map.new(partitions, fn {index, {supervisor, _worker}} -> {{index, 0}, {{:partition, index}, supervisor}} end)
      )

      %{partitions: Map.new(partitions, fn {index, {_supervisor, worker}} -> {index, worker} end)}
    end

    test "sends a key to the partition a classic producer would", ctx do
      keys = for n <- 1..20, do: "key-#{n}"

      for key <- keys do
        send_message(ctx.router, key, key)
        worker = Map.fetch!(ctx.partitions, Hash.partition(:murmur3_32, key, 3))
        assert_receive {:sent, ^worker, ^key, _from}
      end

      # Not one partition only.
      assert keys |> Enum.map(&Hash.partition(:murmur3_32, &1, 3)) |> Enum.uniq() |> length() > 1
    end

    test "holds every key while a migrated partition hands back, then routes by hash", ctx do
      {low, low_worker} = segment()
      {high, high_worker} = segment()

      # The broker seals every partition at once, and the segments it adds span every hash.
      layout(ctx.router, %{{3, 1} => {@lower, low}, {4, 1} => {@upper, high}}, %{})
      for _partition <- 1..3, do: assert_receive({:sealed, _worker, _router})

      send_message(ctx.router, "low", @low)
      send_message(ctx.router, "high", @high)
      assert held(ctx.router) == ["high", "low"]

      for {_index, worker} <- Enum.take(ctx.partitions, 2), do: send(ctx.router, {:handed_back, worker})
      assert held(ctx.router) == ["high", "low"]

      for {_index, worker} <- Enum.drop(ctx.partitions, 2), do: send(ctx.router, {:handed_back, worker})
      assert_receive {:sent, ^low_worker, "low", _from}
      assert_receive {:sent, ^high_worker, "high", _from}
    end
  end

  test "fails a crashed worker's sends, and holds others until it is back", ctx do
    {supervisor, worker} = segment()
    layout(ctx.router, %{{0, 1} => {@whole, supervisor}})

    ref = send_message(ctx.router, "lost", @low)
    assert_receive {:sent, ^worker, "lost", _from}
    Process.exit(worker, :kill)
    assert_receive {^ref, {:error, {:producer_died, :killed}}}

    send_message(ctx.router, "after", @low)
    assert_receive {:sent, restarted, "after", _from}, 1_000
    assert restarted != worker
  end

  test "answers a send that waits past its send timeout" do
    router = start_supervised!({Router, topic: "topic://public/default/t", send_timeout: 50}, id: :short)
    {parent, _worker} = segment()
    layout(router, %{{0, 1} => {@whole, parent}})
    {low, _low_worker} = segment()
    layout(router, %{{1, 2} => {@whole, low}}, %{{0, 1} => parent})

    ref = send_message(router, "late", @low)
    assert_receive {^ref, {:error, :send_timeout}}, 1_000
  end

  test "refuses a new send while as many wait as it may hold" do
    router = start_supervised!({Router, topic: "topic://public/default/t", max_pending_messages: 1}, id: :small)
    {parent, _worker} = segment()
    layout(router, %{{0, 1} => {@whole, parent}})
    {low, _low_worker} = segment()
    layout(router, %{{1, 2} => {@whole, low}}, %{{0, 1} => parent})

    send_message(router, "waits", @low)
    ref = send_message(router, "refused", @low)
    assert_receive {^ref, {:error, :producer_queue_full}}
  end

  test "gives a send handed back to another segment the time it first took it, for one deadline", ctx do
    {parent, parent_worker} = segment()
    layout(ctx.router, %{{0, 1} => {@whole, parent}})
    send_message(ctx.router, "moved", @low)
    assert_receive {:sent_with, "moved", _opts, taken_at}

    {child, child_worker} = segment()
    layout(ctx.router, %{{1, 2} => {@whole, child}}, %{{0, 1} => parent})
    assert_receive {:sealed, ^parent_worker, router}
    send(router, {:handed_back, parent_worker})

    assert_receive {:sent, ^child_worker, "moved", _from}
    assert_receive {:sent_with, "moved", _opts, ^taken_at}
  end

  test "follows a segment whose supervisor restarted, once the layout brings the new one", ctx do
    {old, old_worker} = segment()
    layout(ctx.router, %{{0, 1} => {@whole, old}})
    assert GenServer.call(ctx.router, :ready?)

    ref = Process.monitor(old)
    stop_supervised!(supervisor_id(old))
    assert_receive {:DOWN, ^ref, :process, ^old, _reason}
    # The router asks the controller, here the test process, for the layout again.
    assert_receive :push_layout, 1_000
    refute GenServer.call(ctx.router, :ready?)

    {new, new_worker} = segment()
    layout(ctx.router, %{{0, 1} => {@whole, new}})
    send_message(ctx.router, "after", @low)
    assert_receive {:sent, ^new_worker, "after", _from}, 1_000
    refute new_worker == old_worker
  end

  test "refuses a send from the worker it would go to", ctx do
    {supervisor, worker} = segment()
    layout(ctx.router, %{{0, 1} => {@whole, supervisor}})

    ref = send_message(ctx.router, "to itself", @low, worker)
    assert_receive {^ref, {:error, :calling_self}}
    refute_received {:sent, ^worker, "to itself", _from}
  end

  test "keeps a send it holds when a send handed back joins it, even at the pending limit" do
    router = start_supervised!({Router, topic: "topic://public/default/t", max_pending_messages: 1}, id: :keep)
    {parent, parent_worker} = segment()
    layout(router, %{{0, 1} => {@whole, parent}})
    send_message(router, "handed back", @low)
    assert_receive {:sent, ^parent_worker, "handed back", _from}

    # The successor's supervisor has gone, so everything waits for the layout that replaces it.
    gone = spawn(fn -> :ok end)
    ref = Process.monitor(gone)
    assert_receive {:DOWN, ^ref, :process, ^gone, _reason}
    layout(router, %{{1, 2} => {@whole, gone}}, %{{0, 1} => parent})
    assert_receive {:sealed, ^parent_worker, ^router}

    held = send_message(router, "held", @low)
    send(router, {:handed_back, parent_worker})

    assert router |> held() |> Enum.sort() == ["handed back", "held"]
    refute_received {^held, {:error, :producer_queue_full}}
  end

  test "leaves the pending limit of what it forwards to the worker, as for a partition" do
    router = start_supervised!({Router, topic: "topic://public/default/t", max_pending_messages: 1}, id: :limit)
    {supervisor, worker} = segment()
    layout(router, %{{0, 1} => {@whole, supervisor}})

    send_message(router, "first", @low)
    send_message(router, "second", @low)
    assert_receive {:sent, ^worker, "first", _from}
    assert_receive {:sent, ^worker, "second", _from}
  end

  test "is not ready before its first layout", ctx do
    refute GenServer.call(ctx.router, :ready?)
  end

  # A segment's supervisor, with a worker that reports to the test process.
  defp segment do
    id = make_ref()
    spec = %{id: id, start: {Supervisor, :start_link, [[{Worker, self()}], [strategy: :one_for_one]]}}
    supervisor = start_supervised!(spec)
    Process.put({:segment_id, supervisor}, id)
    {supervisor, worker(supervisor)}
  end

  defp supervisor_id(supervisor), do: Process.get({:segment_id, supervisor})

  defp worker(supervisor) do
    [{_id, worker, :worker, _modules}] = Supervisor.which_children(supervisor)
    worker
  end

  defp held(router), do: router |> :sys.get_state() |> Map.fetch!(:held) |> Enum.map(& &1.payload)

  # The test process stands in for the controller.
  defp layout(router, active, sealed \\ %{}), do: send(router, {:layout, self(), active, sealed})

  defp send_message(router, payload, key, caller \\ self()) do
    ref = make_ref()
    opts = if key, do: [partition_key: key], else: []
    GenServer.cast(router, {:route, payload, opts, {self(), ref}, caller})
    ref
  end
end
