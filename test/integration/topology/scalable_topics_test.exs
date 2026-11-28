defmodule Pulsar.Integration.Topology.ScalableTopicsTest do
  # Scalable topic tests rely on these helpers and on the cluster keeping the layout they create.
  use ExUnit.Case, async: true

  alias Pulsar.Test.Support.System

  @moduletag :integration

  @topic "topic://public/default/scalable-topics-test"

  test "splits a segment into two active children" do
    topic = @topic <> "-split"
    :ok = System.create_scalable_topic(topic)
    :ok = System.split_scalable_segment(topic, 0)

    assert %{"epoch" => 1, "segments" => segments} = System.scalable_topic_metadata(topic)
    assert %{"state" => "SEALED", "childIds" => [left, right]} = segments[0]
    assert %{"parentIds" => [0]} = segments[left]
    assert %{"parentIds" => [0]} = segments[right]
    assert segments |> active_segments() |> hash_ranges() == [{0x0000, 0x7FFF}, {0x8000, 0xFFFF}]
  end

  test "merges two adjacent segments into one active child" do
    topic = @topic <> "-merge"
    :ok = System.create_scalable_topic(topic, 2)

    assert %{"epoch" => 0, "segments" => segments} = System.scalable_topic_metadata(topic)
    assert segments |> active_segments() |> hash_ranges() == [{0x0000, 0x7FFF}, {0x8000, 0xFFFF}]

    :ok = System.merge_scalable_segments(topic, 0, 1)

    assert %{"epoch" => 1, "segments" => segments} = System.scalable_topic_metadata(topic)
    assert %{"state" => "SEALED"} = segments[0]
    assert %{"state" => "SEALED"} = segments[1]
    assert [%{"parentIds" => parents} = merged] = active_segments(segments)
    assert Enum.sort(parents) == [0, 1]
    assert hash_ranges([merged]) == [{0x0000, 0xFFFF}]
  end

  # Fails if the broker setting in docker-compose.yml is dropped or misspelled.
  test "creates topics with auto split and merge turned off" do
    topic = @topic <> "-no-auto-scale"
    :ok = System.create_scalable_topic(topic, 2)

    assert %{"autoScale" => %{"policy" => %{"enabled" => false}}} = System.scalable_topic_stats(topic)
  end

  # produce_messages/3 fails unless the broker acknowledges every message.
  test "produces keyed messages to a scalable topic" do
    topic = @topic <> "-produce"
    :ok = System.create_scalable_topic(topic, 2)
    assert %{"storageSize" => 0} = System.scalable_topic_stats(topic)

    :ok = System.produce_messages(topic, [{"key-1", "msg-1"}, {"key-2", "msg-2"}])

    assert %{"storageSize" => size} = System.scalable_topic_stats(topic)
    assert size > 0
  end

  defp active_segments(segments) do
    segments
    |> Map.values()
    |> Enum.filter(&(&1["state"] == "ACTIVE"))
  end

  defp hash_ranges(segments) do
    segments
    |> Enum.map(fn %{"hashRange" => %{"start" => first, "end" => last}} -> {first, last} end)
    |> Enum.sort()
  end
end
