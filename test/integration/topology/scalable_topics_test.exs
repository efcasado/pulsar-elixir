defmodule Pulsar.Integration.Topology.ScalableTopicsTest do
  # Scalable topic tests rely on these helpers and on the cluster keeping the layout they create.
  use ExUnit.Case, async: true

  alias Pulsar.Test.Support.System

  @moduletag :integration

  setup_all {Pulsar.Test.Case, :setup_namespace}

  setup_all %{namespace: namespace} do
    %{topic: System.topic(namespace, "scalable-topics-test", "topic")}
  end

  test "splits a segment into two active children", %{topic: base_topic} do
    topic = base_topic <> "-split"
    :ok = System.create_scalable_topic(topic)
    :ok = System.split_scalable_segment(topic, 0)

    assert %{"epoch" => 1, "segments" => segments} = System.scalable_topic_metadata(topic)
    assert %{"state" => "SEALED", "childIds" => [left, right]} = segments[0]
    assert %{"parentIds" => [0]} = segments[left]
    assert %{"parentIds" => [0]} = segments[right]
    assert segments |> active_segments() |> hash_ranges() == [{0x0000, 0x7FFF}, {0x8000, 0xFFFF}]
  end

  test "merges two adjacent segments into one active child", %{topic: base_topic} do
    topic = base_topic <> "-merge"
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
  test "creates topics with auto split and merge turned off", %{topic: base_topic} do
    topic = base_topic <> "-no-auto-scale"
    :ok = System.create_scalable_topic(topic, 2)

    assert %{"autoScale" => %{"policy" => %{"enabled" => false}}} = System.scalable_topic_stats(topic)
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
