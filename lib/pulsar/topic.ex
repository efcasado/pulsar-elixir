defmodule Pulsar.Topic do
  @moduledoc false

  # The naming convention for the individual partitions of a partitioned topic:
  # `"<base>-partition-<index>"`. Per-partition worker name bases follow the same convention.

  @separator "-partition-"

  @doc """
  Builds the partition name for `base` (a topic or resource name) at `index`.

      iex> Pulsar.Topic.partition("persistent://public/default/t", 3)
      "persistent://public/default/t-partition-3"
  """
  @spec partition(String.t() | atom(), non_neg_integer()) :: String.t()
  def partition(base, index), do: "#{base}#{@separator}#{index}"

  @doc """
  Whether `topic` names a Pulsar 5 scalable topic.

      iex> Pulsar.Topic.scalable?("topic://public/default/t")
      true

      iex> Pulsar.Topic.scalable?("persistent://public/default/t")
      false
  """
  @spec scalable?(String.t()) :: boolean()
  def scalable?("topic://" <> _rest), do: true
  def scalable?(_topic), do: false

  @doc """
  Whether `topic` names a segment of a scalable topic, which the broker manages.

      iex> Pulsar.Topic.segment?("segment://public/default/t/0000-ffff-0")
      true

      iex> Pulsar.Topic.segment?("topic://public/default/t")
      false
  """
  @spec segment?(String.t()) :: boolean()
  def segment?("segment://" <> _rest), do: true
  def segment?(_topic), do: false

  @doc """
  Builds the topic backing one segment of the scalable topic `parent`, the way the broker
  names it: the segment's hash range in four-digit hex, then its id.

      iex> Pulsar.Topic.segment("topic://public/default/t", 0x0000, 0x7FFF, 2)
      "segment://public/default/t/0000-7fff-2"
  """
  @spec segment(String.t(), non_neg_integer(), non_neg_integer(), non_neg_integer()) :: String.t()
  def segment("topic://" <> name, hash_start, hash_end, segment_id) do
    "segment://#{name}/#{hex(hash_start)}-#{hex(hash_end)}-#{segment_id}"
  end

  @doc """
  Builds the name of the worker for segment `segment_id` of a resource named `base`.

      iex> Pulsar.Topic.segment_name("orders-billing", 3)
      "orders-billing-segment-3"
  """
  @spec segment_name(String.t() | atom(), non_neg_integer()) :: String.t()
  def segment_name(base, segment_id), do: "#{base}-segment-#{segment_id}"

  defp hex(hash), do: hash |> Integer.to_string(16) |> String.downcase() |> String.pad_leading(4, "0")
end
