defmodule Pulsar.Consumer.Dispatch do
  @moduledoc false

  # Calls a consumer worker's Pulsar.Consumer.Callback and folds the result back into the
  # worker. Pulsar.Consumer.Worker and Pulsar.Consumer.StreamWorker both go through it, so the
  # callback contract holds the same way whichever worker runs the callback.
  #
  # A worker keeps its callback in :callback_module, :callback_state and :ready, with the fields its
  # callback context names. Nothing reaches a callback before its init/2 has run: until then
  # messages are dropped and calls answer {:error, :not_ready}. What a delivery's result means is
  # left to the worker, since the two acknowledge differently. A callback's {:continue, term}
  # reaches the worker as {:continue, {:callback, term}}, so it cannot match one of the worker's
  # own handle_continue/2 steps.

  require Logger

  @type worker :: Pulsar.Consumer.Worker.t() | Pulsar.Consumer.StreamWorker.t()

  @type noreply ::
          {:noreply, worker()}
          | {:noreply, worker(), timeout() | :hibernate | {:continue, {:callback, term()}}}
          | {:stop, term(), worker()}

  @doc """
  Runs the callback's `init/2` with the worker's context, and marks the worker ready.
  """
  @spec init(worker(), term()) :: {:ok, worker()} | {:error, term()}
  def init(worker, init_args) do
    case worker.callback_module.init(init_args, context(worker)) do
      {:ok, callback_state} -> {:ok, %{worker | callback_state: callback_state, ready: true}}
      {:error, _reason} = error -> error
    end
  end

  @doc """
  Hands a delivered message to the callback, and returns the callback's result as it is.

  Every unusable delivery, including an incomplete chunked message, goes to its own callback so
  that `handle_message/2` can trust what it is given.
  """
  @spec message(worker(), Pulsar.Message.t()) :: term()
  def message(worker, %Pulsar.Message{} = message) do
    if Pulsar.Message.valid?(message) do
      worker.callback_module.handle_message(message, worker.callback_state)
    else
      worker.callback_module.handle_invalid_message(message, worker.callback_state)
    end
  end

  @doc """
  Tells the callback of a subscription event through `callback_fun`, such as `:became_active`.
  """
  @spec notify(worker(), atom()) :: noreply()
  def notify(%{ready: false} = worker, _callback_fun), do: {:noreply, worker}

  def notify(worker, callback_fun) do
    case apply(worker.callback_module, callback_fun, [worker.callback_state]) do
      {:ok, callback_state} ->
        {:noreply, %{worker | callback_state: callback_state}}

      # Kept for callback compatibility: these notifications used the GenServer-style result
      # before {:ok, state} made their notification-only role explicit.
      {:noreply, callback_state} ->
        {:noreply, %{worker | callback_state: callback_state}}

      {:noreply, callback_state, timeout_or_hibernate} ->
        {:noreply, %{worker | callback_state: callback_state}, wrap_continue(timeout_or_hibernate)}

      {:stop, reason, callback_state} ->
        {:stop, reason, %{worker | callback_state: callback_state}}
    end
  end

  @doc """
  Passes a message the worker does not handle itself to the callback's `handle_info/2`.
  """
  @spec handle_info(term(), worker()) :: noreply()
  def handle_info(_message, %{ready: false} = worker), do: {:noreply, worker}

  def handle_info(message, worker) do
    case worker.callback_module.handle_info(message, worker.callback_state) do
      {:noreply, callback_state} ->
        {:noreply, %{worker | callback_state: callback_state}}

      {:noreply, callback_state, timeout_or_hibernate} ->
        {:noreply, %{worker | callback_state: callback_state}, wrap_continue(timeout_or_hibernate)}

      {:stop, reason, callback_state} ->
        {:stop, reason, %{worker | callback_state: callback_state}}
    end
  end

  @doc """
  Passes a continuation a callback returned to the callback's `handle_continue/2`.
  """
  @spec continue(term(), worker()) :: noreply()
  def continue(term, worker) do
    case worker.callback_module.handle_continue(term, worker.callback_state) do
      {:noreply, callback_state} ->
        {:noreply, %{worker | callback_state: callback_state}}

      {:noreply, callback_state, timeout_or_hibernate} ->
        {:noreply, %{worker | callback_state: callback_state}, wrap_continue(timeout_or_hibernate)}

      {:stop, reason, callback_state} ->
        {:stop, reason, %{worker | callback_state: callback_state}}
    end
  end

  @doc """
  Passes a call the worker does not answer itself to the callback's `handle_call/3`.
  """
  @spec handle_call(term(), GenServer.from(), worker()) :: term()
  def handle_call(_request, _from, %{ready: false} = worker), do: {:reply, {:error, :not_ready}, worker}

  def handle_call(request, from, worker) do
    case worker.callback_module.handle_call(request, from, worker.callback_state) do
      {:reply, reply, callback_state} ->
        {:reply, reply, %{worker | callback_state: callback_state}}

      {:reply, reply, callback_state, timeout_or_hibernate} ->
        {:reply, reply, %{worker | callback_state: callback_state}, wrap_continue(timeout_or_hibernate)}

      {:noreply, callback_state} ->
        {:noreply, %{worker | callback_state: callback_state}}

      {:noreply, callback_state, timeout_or_hibernate} ->
        {:noreply, %{worker | callback_state: callback_state}, wrap_continue(timeout_or_hibernate)}

      {:stop, reason, reply, callback_state} ->
        {:stop, reason, reply, %{worker | callback_state: callback_state}}

      {:stop, reason, callback_state} ->
        {:stop, reason, %{worker | callback_state: callback_state}}
    end
  end

  @doc """
  Passes a cast the worker does not handle itself to the callback's `handle_cast/2`.
  """
  @spec handle_cast(term(), worker()) :: noreply()
  def handle_cast(_request, %{ready: false} = worker), do: {:noreply, worker}

  def handle_cast(request, worker) do
    case worker.callback_module.handle_cast(request, worker.callback_state) do
      {:noreply, callback_state} ->
        {:noreply, %{worker | callback_state: callback_state}}

      {:noreply, callback_state, timeout_or_hibernate} ->
        {:noreply, %{worker | callback_state: callback_state}, wrap_continue(timeout_or_hibernate)}

      {:stop, reason, callback_state} ->
        {:stop, reason, %{worker | callback_state: callback_state}}
    end
  end

  @doc """
  Runs the callback's `terminate/2` once, and marks the worker no longer ready. A callback that
  raises there is logged rather than allowed to hide the worker's own exit reason.
  """
  @spec terminate(term(), worker()) :: worker()
  def terminate(_reason, %{ready: false} = worker), do: worker

  def terminate(reason, worker) do
    try do
      worker.callback_module.terminate(reason, worker.callback_state)
    rescue
      error -> Logger.warning("Error in callback terminate function: #{inspect(error)}")
    end

    %{worker | ready: false}
  end

  defp wrap_continue({:continue, term}), do: {:continue, {:callback, term}}
  defp wrap_continue(other), do: other

  defp context(worker) do
    %{
      topic: worker.topic,
      base_topic: worker.base_topic,
      partition: worker.partition,
      segment: worker.segment,
      subscription_name: worker.subscription_name,
      subscription_type: worker.subscription_type,
      consumer_name: worker.consumer_name
    }
  end
end
