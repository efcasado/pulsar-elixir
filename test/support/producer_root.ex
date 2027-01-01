defmodule Pulsar.Test.Support.ProducerRoot do
  @moduledoc """
  Stands in for a producer's root, so that `Pulsar.Producer` sends to a stub worker:

      worker = start_supervised!({StubWorker, answer})
      producer = start_supervised!({ProducerRoot, worker})
  """

  use Agent

  alias Pulsar.Topology.Routes

  def start_link(worker) when is_pid(worker) do
    Agent.start_link(fn ->
      routes = Routes.new(nil)
      {:ok, ^worker} = Routes.start_link(__MODULE__.Started, [worker: worker], routes, 0)
      :ok = Routes.put_partitions(routes, 1, nil)
    end)
  end

  defmodule Started do
    @moduledoc false
    def start_link(worker: worker), do: {:ok, worker}
  end
end
