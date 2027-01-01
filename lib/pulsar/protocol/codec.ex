defmodule Pulsar.Protocol.Codec do
  @moduledoc false

  alias Pulsar.Protocol.Binary.Pulsar.Proto, as: Binary

  # Protobuf does not enforce proto2 required fields when decoding, so an absent
  # one arrives as nil rather than an error. The structs decoded from a frame, and
  # every type nested in them, are checked against this, which holds their required
  # fields and the fields that nest a message. Walking the schema keeps the check
  # complete as the protocol grows.
  @checked_fields (
                    collect = fn
                      _collect, [], acc ->
                        acc

                      collect, [module | rest], acc when is_map_key(acc, module) ->
                        collect.(collect, rest, acc)

                      collect, [module | rest], acc ->
                        %{field_props: field_props, oneof: oneofs} = module.__message_props__()
                        props = Map.values(field_props)
                        oneof_names = Map.new(oneofs, fn {name, index} -> {index, name} end)
                        required = for %{required?: true, name_atom: name} <- props, do: name
                        nested = for %{embedded?: true} = prop <- props, do: oneof_names[prop.oneof] || prop.name_atom
                        types = for %{embedded?: true, type: type} <- props, do: type

                        collect.(collect, types ++ rest, Map.put(acc, module, {required, Enum.uniq(nested)}))
                    end

                    collect.(
                      collect,
                      [
                        Binary.BaseCommand,
                        Binary.BrokerEntryMetadata,
                        Binary.MessageMetadata,
                        Binary.SingleMessageMetadata
                      ],
                      %{}
                    )
                  )

  @doc """
  Decodes a message, unless it or a message nested in it lacks a required field.
  """
  @spec decode(module(), binary()) :: {:ok, struct()} | :error
  def decode(module, binary) do
    message = module.decode(binary)

    if missing_required?(message), do: :error, else: {:ok, message}
  rescue
    _exception -> :error
  end

  defp missing_required?(%module{} = message) do
    {required, nested} = Map.fetch!(@checked_fields, module)

    Enum.any?(required, &is_nil(Map.fetch!(message, &1))) or
      Enum.any?(nested, &missing_required?(Map.fetch!(message, &1)))
  end

  defp missing_required?(messages) when is_list(messages), do: Enum.any?(messages, &missing_required?/1)
  defp missing_required?({_oneof_field, value}), do: missing_required?(value)
  defp missing_required?(_value), do: false
end
