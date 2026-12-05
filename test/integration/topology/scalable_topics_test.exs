defmodule Pulsar.Integration.Topology.ScalableTopicsTest do
  use ExUnit.Case, async: true

  alias Pulsar.Test.Support.System

  @moduletag :integration

  setup_all {Pulsar.Test.Case, :setup_namespace}

  describe "the test cluster" do
    test "splits a segment into two active children", %{namespace: namespace} do
      topic = System.topic(namespace, "scalable-topics-split", "topic")
      :ok = System.create_scalable_topic(topic, 1)

      :ok = System.split_scalable_segment(topic, 0)

      assert %{"epoch" => 1, "segments" => segments} = System.scalable_topic_metadata(topic)
      assert segments |> Map.values() |> Enum.count(&(&1["state"] == "ACTIVE")) == 2
      assert %{"state" => "SEALED", "childIds" => child_ids} = segments[0]
      assert Enum.sort(child_ids) == [1, 2]
      assert %{"state" => "ACTIVE", "parentIds" => [0]} = segments[1]
      assert %{"start" => 0x0000, "end" => 0x7FFF} = segments[1]["hashRange"]
      assert %{"state" => "ACTIVE", "parentIds" => [0]} = segments[2]
      assert %{"start" => 0x8000, "end" => 0xFFFF} = segments[2]["hashRange"]
    end

    test "merges two adjacent segments into one active child", %{namespace: namespace} do
      topic = System.topic(namespace, "scalable-topics-merge", "topic")
      :ok = System.create_scalable_topic(topic, 2)

      assert %{"epoch" => 0, "segments" => segments} = System.scalable_topic_metadata(topic)
      assert segments |> Map.values() |> Enum.count(&(&1["state"] == "ACTIVE")) == 2
      assert %{"state" => "ACTIVE"} = segments[0]
      assert %{"start" => 0x0000, "end" => 0x7FFF} = segments[0]["hashRange"]
      assert %{"state" => "ACTIVE"} = segments[1]
      assert %{"start" => 0x8000, "end" => 0xFFFF} = segments[1]["hashRange"]

      :ok = System.merge_scalable_segments(topic, 0, 1)

      assert %{"epoch" => 1, "segments" => segments} = System.scalable_topic_metadata(topic)
      assert segments |> Map.values() |> Enum.count(&(&1["state"] == "ACTIVE")) == 1
      assert %{"state" => "SEALED", "childIds" => [2]} = segments[0]
      assert %{"state" => "SEALED", "childIds" => [2]} = segments[1]
      assert %{"state" => "ACTIVE"} = segments[2]
      assert %{"start" => 0x0000, "end" => 0xFFFF} = segments[2]["hashRange"]
      assert Enum.sort(segments[2]["parentIds"]) == [0, 1]
    end

    test "creates scalable topics with auto split and merge turned off, as docker-compose.yml configures it",
         %{namespace: namespace} do
      topic = System.topic(namespace, "scalable-topics-no-auto-scale", "topic")
      :ok = System.create_scalable_topic(topic, 2)

      assert %{"autoScale" => %{"policy" => %{"enabled" => false}}} = System.scalable_topic_stats(topic)
    end
  end
end
