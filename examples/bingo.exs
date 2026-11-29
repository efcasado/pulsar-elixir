defmodule BingoPlayer do
  @moduledoc false
  use Pulsar.Consumer.Callback

  require Logger

  def init([game_master, card_size], _context) do
    card = card(card_size)
    IO.puts("#{inspect(self())} started with card: #{inspect(card, charlists: :as_lists)}")
    Process.send(game_master, {:player_ready, self()}, [])
    {:ok, {game_master, card}}
  end

  def handle_message(%Pulsar.Message{payload: payload}, {game_master, card}) do
    number = String.to_integer(payload)

    updated_card = scratch(number, card)

    if length(updated_card) < length(card) do
      if bingo?(updated_card) do
        IO.puts("#{inspect(self())}: 🎉 BINGO!")
        Process.send(game_master, self(), [])
      else
        IO.puts("#{inspect(self())}: scratched #{number}! Card now has: #{inspect(updated_card, charlists: :as_lists)}")
      end
    end

    {:ok, {game_master, updated_card}}
  end

  def bingo?([]), do: true
  def bingo?(_card), do: false

  def scratch(number, card) do
    Enum.reject(card, &(&1 == number))
  end

  defp card(size) do
    1..99
    |> Enum.shuffle()
    |> Enum.take(size)
  end
end

defmodule Main do
  @moduledoc false
  require Logger

  @broker "pulsar://127.0.0.1:6650"
  @topic "persistent://public/default/bingo"

  @num_players 3
  @card_size 5

  def call_numbers([], _producer), do: :ok

  def call_numbers(numbers, producer) do
    [number | other_numbers] = Enum.shuffle(numbers)

    case Pulsar.Producer.send(producer, Integer.to_string(number)) do
      {:ok, _message_id} ->
        IO.puts("#{inspect(self())} calling number: #{number}")
        call_numbers(Enum.shuffle(other_numbers), producer)

      {:error, _reason} ->
        Process.sleep(100)
        call_numbers(numbers, producer)
    end
  end

  def run do
    {:ok, _pid} =
      Pulsar.Client.start_link(
        host: @broker,
        producers: [[topic: @topic, name: :game_master]],
        consumers: consumers(@num_players, @card_size, @topic)
      )

    await_players()

    spawn(fn -> call_numbers(1..99, :game_master) end)

    and_the_winner_is()
  end

  defp await_players(remaining \\ @num_players)

  defp await_players(0), do: :ok

  defp await_players(remaining) do
    receive do
      {:player_ready, _pid} -> await_players(remaining - 1)
    end
  end

  defp consumers(num_players, card_size, topic) do
    Enum.map(1..num_players, fn player_number ->
      name = "player-#{player_number}"

      [
        name: name,
        topic: topic,
        subscription_name: name,
        subscription_type: :exclusive,
        callback_module: BingoPlayer,
        durable: false,
        init_args: [self(), card_size]
      ]
    end)
  end

  defp and_the_winner_is do
    receive do
      winner ->
        IO.puts("🥁 and the winner is ... congratulations, #{inspect(winner)}!!!")
    end
  end
end

Logger.configure(level: :warning)

Main.run()
