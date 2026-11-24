defmodule Mix.Tasks.Kv.Client do
  @shortdoc "Runs the functional smoke test against a running cluster"
  @moduledoc """
  Runs `KVStore.Client.smoke_test/1` against a running router node.

      elixir --sname client --cookie kvstore -S mix kv.client --router router@myhost

  Options:

    * `--router` -- name of the router node (default: `router@<hostname>`)
  """
  use Mix.Task

  @impl true
  def run(argv) do
    {opts, _, _} = OptionParser.parse(argv, strict: [router: :string])

    router =
      case opts[:router] do
        nil ->
          [_, host] = String.split(Atom.to_string(node()), "@")
          String.to_atom("router@" <> host)

        name ->
          String.to_atom(name)
      end

    unless Node.alive?() do
      Mix.raise("""
      this task must run on a distributed node, for instance

          elixir --sname client --cookie kvstore -S mix kv.client --router #{router}
      """)
    end

    case KVStore.Client.smoke_test(router) do
      :ok -> :ok
      {:error, _} -> exit({:shutdown, 1})
    end
  end
end
