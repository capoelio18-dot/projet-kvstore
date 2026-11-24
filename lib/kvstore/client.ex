defmodule KVStore.Client do
  @moduledoc """
  A tiny client library plus a functional smoke test.

  The client does not need to run the `:kvstore` application: it only needs to
  be a node of the same cluster (same cookie) and to know the name of the
  router node.  Every call is an `:erpc` to `KVStore.Router` on that node.

      iex --sname client --cookie kvstore -S mix
      iex> KVStore.Client.put(:"router@host", "a", 1)
      :ok
      iex> KVStore.Client.get(:"router@host", "a")
      {:ok, 1}
  """

  @timeout 15_000

  def put(router, key, value), do: call(router, :put, [key, value])
  def get(router, key), do: call(router, :get, [key])
  def delete(router, key), do: call(router, :delete, [key])
  def keys(router), do: call(router, :keys, [])
  def info(router), do: call(router, :info, [])
  def servers(router), do: call(router, :servers, [])

  defp call(router, fun, args) do
    :erpc.call(router, KVStore.Router, fun, args, @timeout)
  catch
    kind, reason -> {:error, {kind, reason}}
  end

  @doc """
  Waits until the router sees at least `n` server nodes.
  """
  @spec await_cluster(node(), pos_integer(), timeout()) :: :ok | {:error, :timeout}
  def await_cluster(router, n, timeout \\ 15_000) do
    deadline = System.monotonic_time(:millisecond) + timeout
    do_await(router, n, deadline)
  end

  defp do_await(router, n, deadline) do
    servers = servers(router)

    cond do
      is_list(servers) and length(servers) >= n ->
        :ok

      System.monotonic_time(:millisecond) >= deadline ->
        {:error, :timeout}

      true ->
        Process.sleep(100)
        do_await(router, n, deadline)
    end
  end

  # ------------------------------------------------------------------
  # Functional smoke test
  # ------------------------------------------------------------------

  @doc """
  Runs a handful of functional checks against a running cluster and prints a
  report.  Returns `:ok`, or `{:error, failures}`.

      mix kv.client --router router@myhost
  """
  @spec smoke_test(node()) :: :ok | {:error, pos_integer()}
  def smoke_test(router) do
    header(router)

    results = [
      check("router is reachable", fn ->
        match?(l when is_list(l), servers(router))
      end),
      check("cluster has at least one server", fn ->
        length(servers(router)) >= 1
      end),
      check("get of an unknown key returns {:error, :not_found}", fn ->
        get(router, "does-not-exist-#{System.unique_integer()}") == {:error, :not_found}
      end),
      check("put then get returns the value", fn ->
        :ok = put(router, "smoke:a", "alpha")
        get(router, "smoke:a") == {:ok, "alpha"}
      end),
      check("put overwrites a previous value", fn ->
        :ok = put(router, "smoke:a", "beta")
        get(router, "smoke:a") == {:ok, "beta"}
      end),
      check("values may be arbitrary terms", fn ->
        value = %{list: [1, 2, 3], tuple: {:a, :b}, binary: <<1, 2, 3>>}
        :ok = put(router, "smoke:term", value)
        get(router, "smoke:term") == {:ok, value}
      end),
      check("delete removes the key", fn ->
        :ok = put(router, "smoke:gone", 42)
        :ok = delete(router, "smoke:gone")
        get(router, "smoke:gone") == {:error, :not_found}
      end),
      check("delete of an unknown key is not an error", fn ->
        delete(router, "smoke:never-existed") == :ok
      end),
      check("1000 keys can be written and read back", fn ->
        for i <- 1..1000, do: :ok = put(router, "smoke:bulk:#{i}", i * i)
        Enum.all?(1..1000, fn i -> get(router, "smoke:bulk:#{i}") == {:ok, i * i} end)
      end),
      check("keys/0 lists what was written", fn ->
        {:ok, keys} = keys(router)
        Enum.all?(1..1000, fn i -> "smoke:bulk:#{i}" in keys end)
      end),
      check("keys are spread evenly over the servers", fn ->
        spread = key_spread(router)
        IO.puts("      distribution: #{inspect(spread)}")
        n = map_size(spread)
        n == 0 or balanced?(Map.values(spread))
      end),
      check("cleanup", fn ->
        for i <- 1..1000, do: :ok = delete(router, "smoke:bulk:#{i}")
        :ok = delete(router, "smoke:a")
        :ok = delete(router, "smoke:term")
        true
      end)
    ]

    failures = Enum.count(results, &(&1 == false))
    IO.puts("")

    if failures == 0 do
      IO.puts("  #{length(results)} checks passed.\n")
      :ok
    else
      IO.puts("  #{failures} of #{length(results)} checks FAILED.\n")
      {:error, failures}
    end
  end

  defp key_spread(router) do
    router
    |> servers()
    |> Enum.map(fn node ->
      case :erpc.call(node, KVStore.Server, :local_keys, [], @timeout) do
        keys when is_list(keys) -> {node, length(keys)}
        _ -> {node, :error}
      end
    end)
    |> Map.new()
  end

  defp balanced?(counts) do
    counts = Enum.filter(counts, &is_integer/1)
    total = Enum.sum(counts)
    n = length(counts)
    # No node should hold more than twice its fair share.
    n == 0 or total == 0 or Enum.max(counts) <= 2 * (total / n) + 10
  end

  defp header(router) do
    IO.puts("""

      kvstore functional test
      router:  #{router}
      servers: #{inspect(servers(router))}
    """)
  end

  defp check(name, fun) do
    {ok?, detail} =
      try do
        {fun.() == true, ""}
      rescue
        error -> {false, Exception.message(error)}
      catch
        kind, reason -> {false, "#{kind} #{inspect(reason)}"}
      end

    status = if ok?, do: "  ok  ", else: " FAIL "
    IO.puts("  [#{status}] #{name}#{if detail == "", do: "", else: " -- " <> detail}")
    ok?
  end
end
