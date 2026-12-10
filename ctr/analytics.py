"""Independent raw-Parquet SQL profiling. Counts are exact; quantiles/cardinality approximate."""
import argparse
from pathlib import Path
import time

import duckdb

from .common import CATEGORICAL, FEATURES, NUMERIC, read_json, sample_view, sql_string, write_json


def profile(manifest, output):
    started = time.perf_counter()
    out = Path(output)
    out.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect()
    con.execute("SET threads=4")
    con.execute("SET memory_limit='3GB'")
    entries = sample_view(con, manifest)
    invalid = con.execute("SELECT count(*) FROM impressions WHERE label IS NULL OR label NOT IN (0, 1)").fetchone()[0]
    if invalid:
        raise ValueError(f"Invalid labels: {invalid}")
    con.execute("""CREATE TEMP TABLE daily AS SELECT day, count(*) AS impressions,
        sum(label)::BIGINT AS clicks, avg(label) AS sample_ctr FROM impressions GROUP BY day""")
    con.execute(f"""COPY (SELECT *, lag(sample_ctr) OVER (ORDER BY day) AS previous_day_ctr,
        sum(clicks) OVER (ORDER BY day ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)::DOUBLE /
        sum(impressions) OVER (ORDER BY day ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS rolling_3day_ctr
        FROM daily ORDER BY day) TO {sql_string((out / 'daily_metrics.csv').as_posix())} (HEADER, DELIMITER ',')""")
    cols = NUMERIC + CATEGORICAL
    expressions = ["count(*) AS rows"] + [f"count(*) FILTER (WHERE {c} IS NULL) AS {c}" for c in cols]
    missing = con.execute("SELECT " + ",".join(expressions) + " FROM impressions").fetchone()
    write_json(out / "missingness.json", {"rows": missing[0], "columns": [
        {"column": c, "missing": missing[i + 1], "missing_rate": missing[i + 1] / missing[0]} for i, c in enumerate(cols)]})
    numeric_expressions = []
    for c in NUMERIC:
        numeric_expressions.extend([f"min({c})", f"max({c})", f"avg({c})",
                                    f"approx_quantile({c}, [0.01, 0.5, 0.95, 0.99])"])
    values = con.execute("SELECT " + ",".join(numeric_expressions) + " FROM impressions").fetchone()
    write_json(out / "numeric_profile.json", [dict(zip(["column", "min", "max", "mean", "approx_quantiles_01_50_95_99"],
                                                      [c, *values[i*4:i*4+4]])) for i, c in enumerate(NUMERIC)])
    values = con.execute("SELECT " + ",".join(f"approx_count_distinct({c})" for c in CATEGORICAL) + " FROM impressions").fetchone()
    write_json(out / "categorical_profile.json", [{"column": c, "approx_distinct": int(v)} for c, v in zip(CATEGORICAL, values)])
    # A JSON-encoded value separates NULL from every actual hashed value.
    unions = [f"""SELECT day, {sql_string(c)} AS feature, coalesce(to_json({c})::VARCHAR, 'null') AS value_key,
        count(*) AS impressions, sum(label)::BIGINT AS clicks FROM impressions GROUP BY day, {c}""" for c in FEATURES]
    con.execute("CREATE TEMP TABLE feature_daily AS " + " UNION ALL ".join(unions))
    con.execute(f"""COPY (SELECT * FROM feature_daily ORDER BY day, feature, value_key) TO
        {sql_string((out / 'feature_daily.parquet').as_posix())} (FORMAT PARQUET)""")
    totals = con.execute("SELECT count(*)::BIGINT, sum(label)::BIGINT FROM impressions").fetchone()
    coverage = read_json(manifest)
    write_json(out / "summary.json", {"engine": "DuckDB", "engine_version": duckdb.__version__,
               "scope": coverage["scope"], "source_revision": coverage["revision"], "days": coverage["days"],
               "file_count": len(entries), "impressions": totals[0], "clicks": totals[1],
               "sample_ctr": totals[1] / totals[0], "declared_compressed_input_bytes": coverage["compressed_input_bytes"],
               "physical_bytes_scanned": None, "elapsed_seconds": time.perf_counter() - started,
               "warning": "Development shards are nonrandom. CTR is the released dataset rate, not production CTR."})
    print(f"DuckDB profiled {totals[0]:,} rows; {totals[1]:,} clicks", flush=True)
    con.close()


def verify(duckdb_dir, spark_dir, output):
    con = duckdb.connect()
    daily_a = {str(d): (int(n), int(c)) for d, n, c in con.execute(
        f"SELECT day, impressions, clicks FROM read_csv_auto({sql_string(str(Path(duckdb_dir) / 'daily_metrics.csv'))})").fetchall()}
    daily_b = {str(d): (int(n), int(c)) for d, n, c in con.execute(
        f"SELECT day, impressions, clicks FROM read_parquet({sql_string(str(Path(spark_dir) / 'daily' / '*.parquet'))})").fetchall()}
    if daily_a != daily_b:
        raise AssertionError("Independent daily counts differ")
    a = sql_string(str(Path(duckdb_dir) / "feature_daily.parquet"))
    b = sql_string(str(Path(spark_dir) / "features" / "*.parquet"))
    mismatch = con.execute(f"""SELECT count(*) FROM read_parquet({a}) a FULL OUTER JOIN read_parquet({b}) b
        USING(day, feature, value_key) WHERE a.impressions IS DISTINCT FROM b.impressions
        OR a.clicks IS DISTINCT FROM b.clicks""").fetchone()[0]
    if mismatch:
        raise AssertionError(f"Feature count mismatches: {mismatch}")
    write_json(output, {"passed": True, "checks": ["daily impressions", "daily clicks", "feature/day/value impressions and clicks"],
                       "engines": ["DuckDB raw input", "Spark raw input"], "days": len(daily_a), "feature_mismatches": mismatch,
                       "scope": "Exactly the files in the development/full manifest; not a full-source claim"})
    print("PASS: independent raw-source counts agree")


def main():
    p = argparse.ArgumentParser()
    sub = p.add_subparsers(dest="command", required=True)
    a = sub.add_parser("profile")
    a.add_argument("--manifest", default="artifacts/dev_manifest.json")
    a.add_argument("--output", default="artifacts/duckdb")
    v = sub.add_parser("verify")
    v.add_argument("--duckdb-dir", default="artifacts/duckdb")
    v.add_argument("--spark-dir", default="artifacts/spark")
    v.add_argument("--output", default="artifacts/verification.json")
    args = p.parse_args()
    if args.command == "profile":
        profile(args.manifest, args.output)
    else:
        verify(args.duckdb_dir, args.spark_dir, args.output)


if __name__ == "__main__":
    main()
