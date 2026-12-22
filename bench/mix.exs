defmodule MallaJobsBench.MixProject do
  use Mix.Project

  def project do
    [
      app: :malla_jobs_bench,
      version: "0.1.0",
      elixir: "~> 1.17",
      start_permanent: false,
      deps: deps()
    ]
  end

  def application do
    [
      extra_applications: [:logger]
    ]
  end

  defp deps do
    [
      {:malla_jobs, path: ".."},
      {:oban, "~> 2.19"}
    ]
  end
end
