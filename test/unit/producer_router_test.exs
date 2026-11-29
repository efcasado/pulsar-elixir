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
    def handle_cast({:send_message, payload, opts, from, _taken_at}, test) do
      send(test, {:sent, self(), payload, from})
      send(test, {:sent_with, payload, opts})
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

  test "answers a send its worker holds once its send timeout has passed since the router took it" do
    router = start_supervised!({Router, topic: "topic://public/default/t", send_timeout: 50}, id: :deadline)
    {supervisor, worker} = segment()
    layout(router, %{{0, 1} => {@whole, supervisor}})

    ref = send_message(router, "unanswered", @low)
    assert_receive {:sent, ^worker, "unanswered", from}
    assert_receive {^ref, {:error, :send_timeout}}, 1_000

    # The worker's answer, once it comes, has no one left to go to.
    GenServer.reply(from, {:ok, :stored})
    assert router |> :sys.get_state() |> Map.fetch!(:relays) == %{}
    refute_received {^ref, _reply}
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

  test "counts what its workers hold against the pending limit" do
    router = start_supervised!({Router, topic: "topic://public/default/t", max_pending_messages: 1}, id: :limit)
    {supervisor, worker} = segment()
    layout(router, %{{0, 1} => {@whole, supervisor}})

    send_message(router, "forwarded", @low)
    assert_receive {:sent, ^worker, "forwarded", from}
    ref = send_message(router, "refused", @low)
    assert_receive {^ref, {:error, :producer_queue_full}}

    GenServer.reply(from, {:ok, :stored})
    send_message(router, "taken", @low)
    assert_receive {:sent, ^worker, "taken", _from}
  end

  test "fixes a delivery delay when it takes the send, so that a second segment keeps it", ctx do
    {supervisor, _worker} = segment()
    layout(ctx.router, %{{0, 1} => {@whole, supervisor}})
    before = System.system_time(:millisecond)

    GenServer.cast(ctx.router, {:route, "delayed", [deliver_after: 60_000], {self(), make_ref()}, self()})
    assert_receive {:sent_with, "delayed", opts}
    refute Keyword.has_key?(opts, :deliver_after)
    assert Keyword.fetch!(opts, :deliver_at_time) >= before + 60_000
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
