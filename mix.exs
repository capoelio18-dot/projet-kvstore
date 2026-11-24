defmodule KVStore.MixProject do
  use Mix.Project

  def project do
    [
      app: :kvstore,
      version: "0.1.0",
      elixir: "~> 1.15",
      start_permanent: Mix.env() == :prod,
      deps: deps()
    ]
  end

  # `:kvstore` is started explicitly by the boot scripts and by the grading
  # harness *after* the application environment has been configured, so the
  # application must read all of its configuration at start time.
  def application do
    [
      extra_applications: [:logger, :crypto],
      mod: {KVStore.Application, []}
    ]
  end

  defp deps do
    [
      {:libcluster, "~> 3.3"}
    ]
  end
end
