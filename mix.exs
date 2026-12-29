defmodule MallaJobs.MixProject do
  use Mix.Project

  @version "0.2.0"
  @source_url "https://github.com/netkubes/malla_jobs"

  def project do
    [
      app: :malla_jobs,
      version: @version,
      elixir: "~> 1.17",
      description: "PostgreSQL-backed durable at-least-once job queue plugin for Malla.",
      package: package(),
      source_url: @source_url,
      homepage_url: "https://hexdocs.pm/malla_jobs",
      start_permanent: Mix.env() == :prod,
      deps: deps(),
      name: "MallaJobs",
      docs: docs(),
      dialyzer: dialyzer()
    ]
  end

  def application do
    [
      extra_applications: [:logger],
      mod: {MallaJobs.Application, []}
    ]
  end

  defp deps do
    [
      {:malla, "~> 0.1.0"},
      {:nimble_options, "~> 1.0"},
      {:ecto_sql, "~> 3.11"},
      {:postgrex, "~> 0.17"},
      {:jason, "~> 1.4"},
      {:telemetry_metrics, "~> 1.0", optional: true},
      {:ex_doc, "~> 0.40", only: :dev, runtime: false},
      {:dialyxir, "~> 1.4", only: [:dev, :test], runtime: false}
    ]
  end

  defp package do
    [
      licenses: ["Apache-2.0"],
      maintainers: ["Carlos González"],
      links: %{
        "GitHub" => @source_url,
        "Docs" => "https://hexdocs.pm/malla_jobs",
        "Changelog" => "https://hexdocs.pm/malla_jobs/changelog.html"
      },
      files: ~w(lib guides priv/ai .formatter.exs mix.exs README.md LICENSE NOTICE CHANGELOG.md)
    ]
  end

  defp docs do
    [
      main: "readme",
      logo: "assets/logo.svg",
      assets: %{"assets" => "assets"},
      source_ref: "v#{@version}",
      source_url: @source_url,
      extras: extras(),
      groups_for_extras: groups_for_extras(),
      groups_for_modules: groups_for_modules(),
      before_closing_body_tag: &before_closing_body_tag/1
    ]
  end

  defp extras do
    [
      "README.md": [title: "Overview"],
      "guides/01-quick-start.md": [title: "Quick Start", filename: "quick-start"],
      "guides/02-architecture.md": [title: "Architecture & Guarantees", filename: "architecture"],
      "guides/03-retries-and-rate-limiting.md": [
        title: "Retries & Rate Limiting",
        filename: "retries-and-rate-limiting"
      ],
      "guides/04-telemetry-and-periodic.md": [
        title: "Telemetry & Periodic Tasks",
        filename: "telemetry-and-periodic"
      ],
      "guides/05-production-and-testing.md": [
        title: "Production & Testing",
        filename: "production-and-testing"
      ],
      "guides/06-building-plugins.md": [
        title: "Building Plugins",
        filename: "building-plugins"
      ],
      "guides/07-benchmarks.md": [
        title: "Benchmarks & Comparison",
        filename: "benchmarks"
      ],
      "CHANGELOG.md": [title: "Changelog"],
      LICENSE: [title: "License"]
    ]
  end

  defp groups_for_extras do
    [
      Guides: ~r{^guides/}
    ]
  end

  defp groups_for_modules do
    [
      Core: [
        MallaJobs,
        MallaJobs.Job,
        MallaJobs.Worker
      ],
      "Rate Limiting & Periodic": [
        MallaJobs.RateLimiter,
        MallaJobs.Periodic
      ],
      "Serialization, Migrations & Telemetry": [
        MallaJobs.Serializer,
        MallaJobs.Migrations.PendingJobs00,
        MallaJobs.Migrations.PendingJobs01,
        MallaJobs.Telemetry
      ]
    ]
  end

  defp dialyzer do
    [
      plt_local_path: "priv/plts",
      plt_core_path: "priv/plts",
      plt_add_apps: [:ex_unit, :mix, :telemetry_metrics]
    ]
  end

  defp before_closing_body_tag(:html) do
    """
    <script src="https://cdn.jsdelivr.net/npm/mermaid@10.9.3/dist/mermaid.min.js"></script>
    <script>
      document.addEventListener("DOMContentLoaded", function () {
        mermaid.initialize({
          startOnLoad: false,
          theme: document.body.className.includes("dark") ? "dark" : "default"
        });
        let id = 0;
        for (const codeEl of document.querySelectorAll("pre code.mermaid")) {
          const preEl = codeEl.parentElement;
          const graphDefinition = codeEl.textContent;
          const graphEl = document.createElement("div");
          const graphId = "mermaid-graph-" + id++;
          mermaid.render(graphId, graphDefinition).then(({svg, bindFunctions}) => {
            graphEl.innerHTML = svg;
            bindFunctions?.(graphEl);
            preEl.insertAdjacentElement("afterend", graphEl);
            preEl.remove();
          });
        }
      });
    </script>
    """
  end

  defp before_closing_body_tag(_), do: ""
end
