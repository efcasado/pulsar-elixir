defmodule Pulsar.Client.Bootstrap do
  @moduledoc false

  use GenServer

  alias Pulsar.Backoff
  alias Pulsar.Client

  require Logger

  def start_link({kind, opts}) do
    GenServer.start_link(__MODULE__, {kind, opts})
  end

  @impl true
  def init({kind, opts}) do
    client = Keyword.fetch!(opts, :name)
    pending = Keyword.fetch!(opts, kind)

    state = %{client: client, kind: kind, pending: pending, declared: length(pending), backoff: 0}

    {:ok, attempt(state)}
  end

  @impl true
  def handle_info(:retry, state) do
    {:noreply, attempt(state)}
  end

  defp attempt(%{pending: []} = state), do: state

  defp attempt(state) do
    supervisor = Client.resource_supervisor(state.kind, state.client)

    {pending, last_error} = Enum.reduce(state.pending, {[], nil}, &start(&1, supervisor, &2))

    reschedule(%{state | pending: Enum.reverse(pending)}, last_error)
  end

  defp start({module, opts} = resource, supervisor, {pending, _last_error} = acc) do
    case module.start(opts) do
      {:ok, _pid} ->
        acc

      {:ok, _pid, _info} ->
        acc

      {:error, {:already_started, pid} = reason} ->
        if owned_by?(pid, supervisor), do: acc, else: {[resource | pending], reason}

      {:error, reason} ->
        {[resource | pending], reason}
    end
  end

  # Only a child of this resource supervisor satisfies the declaration. A registered pid
  # owned elsewhere is a name collision, so keep retrying until the name becomes available.
  defp owned_by?(pid, supervisor) do
    List.keymember?(DynamicSupervisor.which_children(supervisor), pid, 1)
  end

  defp reschedule(%{pending: []} = state, _last_error) do
    if state.backoff > 0 do
      Logger.info("Pulsar client #{inspect(state.client)}: all #{state.declared} declared #{state.kind} are running")
    end

    %{state | backoff: 0}
  end

  defp reschedule(state, last_error) do
    wait = Backoff.next(state.backoff)
    running = state.declared - length(state.pending)

    Logger.error(
      "Pulsar client #{inspect(state.client)}: #{running} of #{state.declared} declared " <>
        "#{state.kind} running (#{inspect(last_error)}); retrying in #{wait}ms"
    )

    Process.send_after(self(), :retry, wait)

    %{state | backoff: wait}
  end
end
