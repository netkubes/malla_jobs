{opts, _argv, _invalid} =
  OptionParser.parse(System.argv(),
    strict: [db_url: :string, runs: :integer, out: :string]
  )

db_url =
  opts[:db_url] ||
    System.get_env("BENCH_DB_URL") ||
    raise("Set BENCH_DB_URL or pass --db-url ecto://postgres@127.0.0.1:54399/malla_jobs_bench")

Logger.configure(level: :warning)

Bench.Runner.run(
  db_url: db_url,
  runs: Keyword.get(opts, :runs, 3),
  out: Keyword.get(opts, :out)
)
