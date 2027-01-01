defmodule Pulsar.Producer.RouterTest do
  @moduledoc false
  use ExUnit.Case, async: true

  alias Pulsar.Hash
  alias Pulsar.Producer.Message
  alias Pulsar.Producer.Router

  @lower_half_key "key-5"
  @upper_half_key "key-1"
  @whole_range {0x0000, 0xFFFF}
  @lower_half {0x0000, 0x7FFF}
  @upper_half {0x8000, 0xFFFF}

  defmodule FakeSegmentWorker do
    @moduledoc false
    use GenServer

    def start_link(test), do: GenServer.start_link(__MODULE__, test)

    @impl true
    def init(test), do: {:ok, test}

    @impl true
    def handle_cast({:send_message, payload, metadata, from, taken_at, admission}, test) do
      sent = %{payload: payload, metadata: metadata, from: from, taken_at: taken_at, admission: admission}
      send(test, {:sent, self(), sent})
      {:noreply, test}
    end

    @impl true
    def handle_info({:segment_sealed, router}, test) do
      send(test, {:sealed, self(), router})
      {:noreply, test}
    end
  end

  test "the keys these tests use hash into opposite halves of the range" do
    assert Hash.segment_hash(@lower_half_key) <= 0x7FFF
    assert Hash.segment_hash(@upper_half_key) >= 0x8000
  end

  describe "before its first layout" do
    test "is not ready" do
      router = start_router()

      refute GenServer.call(router, :ready?)
    end

    test "answers a send as not ready" do
      router = start_router()

      ref = send_message(router, "early", partition_key: @lower_half_key)

      assert_receive {^ref, {:error, :not_ready}}
    end
  end

  describe "with a layout" do
    test "sends a key to the segment that holds its hash, and relays the answer" do
      router = start_router()
      {lower, lower_worker} = start_segment()
      {upper, upper_worker} = start_segment()
      push_layout(router, %{{0, 1} => {@lower_half, lower}, {1, 1} => {@upper_half, upper}})

      ref = send_message(router, "lower", partition_key: @lower_half_key)
      assert_receive {:sent, ^lower_worker, %{payload: "lower", from: from}}
      GenServer.reply(from, {:ok, :stored})
      assert_receive {^ref, {:ok, :stored}}

      send_message(router, "upper", partition_key: @upper_half_key)
      assert_receive {:sent, ^upper_worker, %{payload: "upper"}}
    end

    test "held and forwarded sends release the large binary behind a payload and key" do
      router = start_router()
      {parent, parent_worker} = start_segment()
      push_layout(router, %{{0, 1} => {@whole_range, parent}})
      {child, child_worker} = start_segment()
      push_layout(router, %{{1, 2} => {@whole_range, child}}, %{{0, 1} => parent})
      payload = binary_part(:binary.copy("x", 4_000_000), 100, 1024)
      send_message(router, payload, partition_key: payload)
      assert %{held: [held]} = :sys.get_state(router)

      send(router, {:handed_back, parent_worker})
      assert_receive {:sent, ^child_worker, %{payload: ^payload}}
      assert [relay] = Map.values(:sys.get_state(router).relays)

      for entry <- [held, relay], part <- [entry.payload, entry.metadata.partition_key] do
        assert part == payload
        assert :binary.referenced_byte_size(part) == byte_size(payload)
      end
    end

    test "sends a message without a key to an active segment" do
      router = start_router()
      {segment, worker} = start_segment()
      push_layout(router, %{{0, 1} => {@whole_range, segment}})

      send_message(router, "keyless")

      assert_receive {:sent, ^worker, %{payload: "keyless"}}
    end

    test "refuses a send from the worker it would go to" do
      router = start_router()
      {segment, worker} = start_segment()
      push_layout(router, %{{0, 1} => {@whole_range, segment}})

      ref = send_message(router, "to itself", [partition_key: @lower_half_key], worker)

      assert_receive {^ref, {:error, :calling_self}}
      refute_received {:sent, ^worker, %{payload: "to itself"}}
    end

    test "leaves the pending limit of what it forwards to the worker, as for a partition" do
      router = start_router(max_pending_messages: 1)
      {segment, worker} = start_segment()
      push_layout(router, %{{0, 1} => {@whole_range, segment}})

      send_message(router, "first", partition_key: @lower_half_key)
      send_message(router, "second", partition_key: @lower_half_key)

      assert_receive {:sent, ^worker, %{payload: "first"}}
      assert_receive {:sent, ^worker, %{payload: "second"}}
    end

    test "fails the sends of a worker that crashed, and holds others until it is back" do
      router = start_router()
      {segment, worker} = start_segment()
      push_layout(router, %{{0, 1} => {@whole_range, segment}})

      # A small map can give back the relays in send order even without sorting.
      refs = for i <- 1..64, do: send_message(router, "lost-#{i}", partition_key: @lower_half_key)
      assert_receive {:sent, ^worker, %{payload: "lost-64"}}
      Process.exit(worker, :kill)

      for expected <- refs do
        assert_receive {ref, {:error, {:producer_died, :killed}}}
        assert ref == expected
      end

      send_message(router, "after", partition_key: @lower_half_key)
      assert_receive {:sent, restarted_worker, %{payload: "after"}}, 1_000
      refute restarted_worker == worker
    end

    test "asks for the layout again when a segment's supervisor stops, and follows the new one" do
      router = start_router()
      {old_segment, old_worker} = start_segment(:old_segment)
      push_layout(router, %{{0, 1} => {@whole_range, old_segment}})
      assert GenServer.call(router, :ready?)

      ref = Process.monitor(old_segment)
      stop_supervised!(:old_segment)
      assert_receive {:DOWN, ^ref, :process, ^old_segment, _reason}
      assert_receive :push_layout, 1_000
      refute GenServer.call(router, :ready?)

      {new_segment, new_worker} = start_segment()
      push_layout(router, %{{0, 1} => {@whole_range, new_segment}})
      send_message(router, "after", partition_key: @lower_half_key)
      assert_receive {:sent, ^new_worker, %{payload: "after"}}, 1_000
      refute new_worker == old_worker
    end
  end

  describe "a split" do
    test "sends again, in order, what the sealed segment hands back, then what came meanwhile" do
      router = start_router()
      {parent, parent_worker} = start_segment()
      push_layout(router, %{{0, 1} => {@whole_range, parent}})
      first = send_message(router, "first", partition_key: @lower_half_key)
      stored = send_message(router, "stored", partition_key: @lower_half_key)
      assert_receive {:sent, ^parent_worker, %{payload: "first"}}
      assert_receive {:sent, ^parent_worker, %{payload: "stored", from: stored_from}}

      {lower, lower_worker} = start_segment()
      {upper, _upper_worker} = start_segment()
      push_layout(router, %{{1, 2} => {@lower_half, lower}, {2, 2} => {@upper_half, upper}}, %{{0, 1} => parent})
      assert_receive {:sealed, ^parent_worker, ^router}

      later = send_message(router, "later", partition_key: @lower_half_key)
      assert held_payloads(router) == ["later"]

      GenServer.reply(stored_from, {:ok, :stored})
      send(router, {:handed_back, parent_worker})

      assert_receive {:sent, ^lower_worker, resent}
      assert_receive {:sent, ^lower_worker, sent_meanwhile}
      assert {resent.payload, sent_meanwhile.payload} == {"first", "later"}
      refute_received {:sent, _worker, %{payload: "stored"}}
      assert_receive {^stored, {:ok, :stored}}
      assert_receive {:segment_retired, {0, 1}}

      GenServer.reply(resent.from, {:ok, :resent})
      assert_receive {^first, {:ok, :resent}}
      refute_received {^later, _reply}
    end

    test "holds a key for either child while the sealed segment, which covered every hash, hands back" do
      router = start_router()
      {parent, parent_worker} = start_segment()
      push_layout(router, %{{0, 1} => {@whole_range, parent}})

      {lower, lower_worker} = start_segment()
      {upper, upper_worker} = start_segment()
      push_layout(router, %{{1, 2} => {@lower_half, lower}, {2, 2} => {@upper_half, upper}}, %{{0, 1} => parent})

      send_message(router, "lower", partition_key: @lower_half_key)
      send_message(router, "upper", partition_key: @upper_half_key)
      assert router |> held_payloads() |> Enum.sort() == ["lower", "upper"]

      send(router, {:handed_back, parent_worker})
      assert_receive {:sent, ^lower_worker, %{payload: "lower"}}
      assert_receive {:sent, ^upper_worker, %{payload: "upper"}}
    end

    test "sends what is handed back with the options and the time it was first taken with" do
      router = start_router()
      {parent, parent_worker} = start_segment()
      push_layout(router, %{{0, 1} => {@whole_range, parent}})
      opts = [partition_key: @lower_half_key, deliver_at_time: 1_234]
      metadata = Message.encode("delayed", opts, false)
      send_message(router, "delayed", opts)
      assert_receive {:sent, ^parent_worker, %{payload: "delayed", metadata: ^metadata, taken_at: taken_at}}

      {lower, lower_worker} = start_segment()
      {upper, _upper_worker} = start_segment()
      push_layout(router, %{{1, 2} => {@lower_half, lower}, {2, 2} => {@upper_half, upper}}, %{{0, 1} => parent})
      assert_receive {:sealed, ^parent_worker, ^router}
      send(router, {:handed_back, parent_worker})

      assert_receive {:sent, ^lower_worker, %{payload: "delayed", metadata: ^metadata, taken_at: ^taken_at}}
    end

    test "fails what a sealed segment had, if its worker goes down before handing back" do
      router = start_router()
      {parent, parent_worker} = start_segment()
      push_layout(router, %{{0, 1} => {@whole_range, parent}})
      ref = send_message(router, "lost", partition_key: @lower_half_key)
      assert_receive {:sent, ^parent_worker, %{payload: "lost"}}

      {lower, _lower_worker} = start_segment()
      {upper, _upper_worker} = start_segment()
      push_layout(router, %{{1, 2} => {@lower_half, lower}, {2, 2} => {@upper_half, upper}}, %{{0, 1} => parent})
      assert_receive {:sealed, ^parent_worker, ^router}
      Process.exit(parent_worker, :kill)

      assert_receive {^ref, {:error, {:producer_died, :killed}}}
      assert_receive {:segment_retired, {0, 1}}
    end

    test "answers a send it holds past its send timeout" do
      router = start_router(send_timeout: 50)
      {parent, _parent_worker} = start_segment()
      push_layout(router, %{{0, 1} => {@whole_range, parent}})
      {child, _child_worker} = start_segment()
      push_layout(router, %{{1, 2} => {@whole_range, child}}, %{{0, 1} => parent})

      ref = send_message(router, "late", partition_key: @lower_half_key)

      assert_receive {^ref, {:error, :send_timeout}}, 1_000
    end

    test "refuses a new send while it holds as many as it may" do
      router = start_router(max_pending_messages: 1)
      {parent, _parent_worker} = start_segment()
      push_layout(router, %{{0, 1} => {@whole_range, parent}})
      {child, _child_worker} = start_segment()
      push_layout(router, %{{1, 2} => {@whole_range, child}}, %{{0, 1} => parent})

      send_message(router, "held", partition_key: @lower_half_key)
      ref = send_message(router, "refused", partition_key: @lower_half_key)

      assert_receive {^ref, {:error, :producer_queue_full}}
    end

    test "keeps a send it holds when a handed back one joins it, even at the pending limit" do
      router = start_router(max_pending_messages: 1)
      {parent, parent_worker} = start_segment()
      push_layout(router, %{{0, 1} => {@whole_range, parent}})
      send_message(router, "handed back", partition_key: @lower_half_key)
      assert_receive {:sent, ^parent_worker, %{payload: "handed back"}}

      push_layout(router, %{{1, 2} => {@whole_range, stopped_segment()}}, %{{0, 1} => parent})
      assert_receive {:sealed, ^parent_worker, ^router}

      held = send_message(router, "held", partition_key: @lower_half_key)
      send(router, {:handed_back, parent_worker})

      assert router |> held_payloads() |> Enum.sort() == ["handed back", "held"]
      refute_received {^held, {:error, :producer_queue_full}}
    end
  end

  describe "a merge" do
    test "orders sends handed back by different workers before the sends held for a restarting segment" do
      router = start_router()
      {lower, lower_worker} = start_segment()
      {upper, upper_worker} = start_segment()
      push_layout(router, %{{1, 1} => {@lower_half, lower}, {2, 1} => {@upper_half, upper}})

      send_message(router, "first", partition_key: @lower_half_key)
      send_message(router, "second", partition_key: @upper_half_key)
      send_message(router, "third", partition_key: @lower_half_key)

      push_layout(router, %{{3, 2} => {@whole_range, stopped_segment()}})
      assert_receive {:sealed, ^lower_worker, ^router}
      assert_receive {:sealed, ^upper_worker, ^router}
      send_message(router, "fourth", partition_key: @lower_half_key)
      send(router, {:handed_back, upper_worker})
      send_message(router, "fifth", partition_key: @upper_half_key)
      send(router, {:handed_back, lower_worker})

      {merged, merged_worker} = start_segment()
      push_layout(router, %{{3, 2} => {@whole_range, merged}})

      for expected <- ~w(first second third fourth fifth) do
        assert_receive {:sent, ^merged_worker, message}, 1_000
        assert message.payload == expected
        assert message.admission == :accepted
      end
    end

    test "sends what it had accepted to the merged segment as accepted, in order and with its time, and later sends as new" do
      router = start_router()
      {lower, lower_worker} = start_segment()
      {upper, upper_worker} = start_segment()
      push_layout(router, %{{1, 1} => {@lower_half, lower}, {2, 1} => {@upper_half, upper}})
      send_message(router, "lower", partition_key: @lower_half_key)
      send_message(router, "upper", partition_key: @upper_half_key)
      assert_receive {:sent, ^lower_worker, %{payload: "lower", taken_at: lower_taken_at}}
      assert_receive {:sent, ^upper_worker, %{payload: "upper", taken_at: upper_taken_at}}

      {merged, merged_worker} = start_segment()
      push_layout(router, %{{3, 2} => {@whole_range, merged}}, %{{1, 1} => lower, {2, 1} => upper})
      held = send_message(router, "held", partition_key: @lower_half_key)
      assert held_payloads(router) == ["held"]

      send(router, {:handed_back, lower_worker})
      send(router, {:handed_back, upper_worker})

      assert_receive {:sent, ^merged_worker, first}
      assert_receive {:sent, ^merged_worker, second}
      assert_receive {:sent, ^merged_worker, third}

      assert Enum.map([first, second, third], &{&1.payload, &1.admission}) == [
               {"lower", :accepted},
               {"held", :accepted},
               {"upper", :accepted}
             ]

      assert {first.taken_at, third.taken_at} == {lower_taken_at, upper_taken_at}
      refute_received {^held, _reply}

      send_message(router, "later", partition_key: @upper_half_key)
      assert_receive {:sent, ^merged_worker, %{payload: "later", admission: :new}}
    end
  end

  describe "the sends it holds" do
    test "count what was handed back against its limit" do
      router = start_router(max_pending_messages: 1)
      {parent, parent_worker} = start_segment()
      push_layout(router, %{{0, 1} => {@whole_range, parent}})
      send_message(router, "handed back", partition_key: @lower_half_key)
      assert_receive {:sent, ^parent_worker, %{payload: "handed back"}}

      push_layout(router, %{{1, 2} => {@whole_range, stopped_segment()}}, %{{0, 1} => parent})
      assert_receive {:sealed, ^parent_worker, ^router}
      send(router, {:handed_back, parent_worker})
      assert held_payloads(router) == ["handed back"]

      ref = send_message(router, "refused", partition_key: @lower_half_key)
      assert_receive {^ref, {:error, :producer_queue_full}}
    end

    test "make room for another once one runs out of time" do
      router = start_router(max_pending_messages: 1, send_timeout: 50)
      {parent, _parent_worker} = start_segment()
      push_layout(router, %{{0, 1} => {@whole_range, parent}})
      {child, _child_worker} = start_segment()
      push_layout(router, %{{1, 2} => {@whole_range, child}}, %{{0, 1} => parent})

      expired = send_message(router, "expired", partition_key: @lower_half_key)
      assert_receive {^expired, {:error, :send_timeout}}, 1_000
      held = send_message(router, "held", partition_key: @lower_half_key)

      assert held_payloads(router) == ["held"]
      refute_received {^held, _reply}
    end
  end

  describe "a regular topic" do
    test "a returned send can expire while another partition is still draining" do
      router = start_router(send_timeout: 100, max_pending_messages: 1)
      {left, _} = start_segment()
      {right, _} = start_segment()
      push_layout(router, %{{0, 0} => {{:partition, 0}, left}, {1, 0} => {{:partition, 1}, right}})
      ref = send_message(router, "old", partition_key: @lower_half_key)
      assert_receive {:sent, owner, %{payload: "old"}}

      {segment, worker} = start_segment()
      push_layout(router, %{{2, 1} => {@whole_range, segment}})
      assert_receive {:sealed, ^owner, ^router}
      assert_receive {:sealed, other, ^router}
      send(router, {:handed_back, owner})
      assert_receive {^ref, {:error, :send_timeout}}, 1_000

      send_message(router, "next", partition_key: @lower_half_key)
      send(router, {:handed_back, other})
      assert_receive {:sent, ^worker, %{payload: "next", admission: :accepted}}
    end

    test "sends a key to the partition a classic producer would" do
      router = start_router()
      {partition_0, partition_0_worker} = start_segment()
      {partition_1, partition_1_worker} = start_segment()
      {partition_2, partition_2_worker} = start_segment()

      push_layout(router, %{
        {0, 0} => {{:partition, 0}, partition_0},
        {1, 0} => {{:partition, 1}, partition_1},
        {2, 0} => {{:partition, 2}, partition_2}
      })

      partition_workers = %{0 => partition_0_worker, 1 => partition_1_worker, 2 => partition_2_worker}
      keys = for n <- 1..20, do: "key-#{n}"
      assert keys |> Enum.map(&Hash.partition(:murmur3_32, &1, 3)) |> Enum.uniq() |> Enum.sort() == [0, 1, 2]

      for key <- keys do
        send_message(router, key, partition_key: key)
        assert_receive {:sent, worker, %{payload: ^key}}
        assert worker == partition_workers[Hash.partition(:murmur3_32, key, 3)]
      end
    end

    test "holds every key until each partition a migration sealed has handed back, then routes by hash" do
      router = start_router()
      {partition_0, partition_0_worker} = start_segment()
      {partition_1, partition_1_worker} = start_segment()
      {partition_2, partition_2_worker} = start_segment()

      push_layout(router, %{
        {0, 0} => {{:partition, 0}, partition_0},
        {1, 0} => {{:partition, 1}, partition_1},
        {2, 0} => {{:partition, 2}, partition_2}
      })

      {lower, lower_worker} = start_segment()
      {upper, upper_worker} = start_segment()
      push_layout(router, %{{3, 1} => {@lower_half, lower}, {4, 1} => {@upper_half, upper}})
      assert_receive {:sealed, ^partition_0_worker, ^router}
      assert_receive {:sealed, ^partition_1_worker, ^router}
      assert_receive {:sealed, ^partition_2_worker, ^router}

      send_message(router, "lower", partition_key: @lower_half_key)
      send_message(router, "upper", partition_key: @upper_half_key)
      assert held_payloads(router) == ["upper", "lower"]

      send(router, {:handed_back, partition_0_worker})
      send(router, {:handed_back, partition_1_worker})
      assert held_payloads(router) == ["upper", "lower"]

      send(router, {:handed_back, partition_2_worker})
      assert_receive {:sent, ^lower_worker, %{payload: "lower"}}
      assert_receive {:sent, ^upper_worker, %{payload: "upper"}}
    end
  end

  defp start_router(opts \\ []) do
    defaults = [topic: "topic://public/default/orders", send_timeout: 30_000, max_pending_messages: false]
    start_supervised!({Router, Keyword.merge(defaults, opts)})
  end

  defp start_segment(id \\ make_ref()) do
    segment =
      start_supervised!(%{
        id: id,
        start: {Supervisor, :start_link, [[{FakeSegmentWorker, self()}], [strategy: :one_for_one]]}
      })

    [{_id, worker, :worker, _modules}] = Supervisor.which_children(segment)
    {segment, worker}
  end

  # A segment whose supervisor has stopped, so that the sends for its range wait.
  defp stopped_segment do
    segment = spawn(fn -> :ok end)
    ref = Process.monitor(segment)
    assert_receive {:DOWN, ^ref, :process, ^segment, _reason}
    segment
  end

  defp push_layout(router, active, sealed \\ %{}) do
    controller = self()
    send(router, {:layout, controller, active, sealed})
  end

  defp send_message(router, payload, opts \\ [], caller \\ self()) do
    ref = make_ref()
    GenServer.cast(router, {:route, payload, Message.encode(payload, opts, false), {self(), ref}, caller})
    ref
  end

  defp held_payloads(router) do
    %{held: held} = :sys.get_state(router)
    Enum.map(held, & &1.payload)
  end
end
