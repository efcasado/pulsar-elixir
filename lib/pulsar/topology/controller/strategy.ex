defmodule Pulsar.Topology.Controller.Strategy do
  @moduledoc false

  # How a topology controller follows its topic: by polling partition metadata, or by following
  # a scalable topic's pushed segment layout as a queue consumer, a stream consumer or a scalable
  # producer. Pulsar.Topology.Controller keeps what they share, the discovery loop and the layout
  # watch's session, and hands the rest to the strategy it chose when it started.
  #
  # A strategy keeps its own state in a field of its own in the controller's state, and changes
  # the tree only from these callbacks, so the controller stays the one process that changes it.

  alias Pulsar.Protocol.Binary.Pulsar.Proto, as: Binary

  @type state :: Pulsar.Topology.Controller.t()
  @type result :: {:noreply, state()} | {:stop, term(), state()}

  @doc "Adds the strategy's own state to the controller's."
  @callback init(state(), opts :: keyword(), controller_opts :: keyword()) :: state()

  @doc "Starts finding the topic's shape, or tries again after a failure."
  @callback discover(state()) :: result()

  @doc """
  Applies a segment layout the watch's session sent, without a broker error, and records its
  epoch in the session, against which the controller refuses an older one.
  """
  @callback handle_layout(state(), Binary.ScalableTopicDAG.t(), Binary.CommandScalableTopicUpdate.t()) :: result()

  @doc """
  Handles a message that is the strategy's own, rather than the session's. One it does not expect
  goes to Pulsar.Topology.Controller.unexpected/2.
  """
  @callback handle_info(message :: term(), state()) :: result()

  @optional_callbacks handle_layout: 3
end
