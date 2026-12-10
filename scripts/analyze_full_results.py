"""Reproducible DuckDB window queries over complete-input Spark aggregates."""
import argparse
from datetime import date, timedelta
from pathlib import Path
import sys
import duckdb
import pyarrow as pa
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from ctr.common import NUMERIC, CATEGORICAL, read_json, write_json

parser = argparse.ArgumentParser()
parser.add_argument("--input-dir", default="artifacts/full_cloud")
args = parser.parse_args()
root = Path(args.input_dir)
commits = read_json(root / "commits.json")
catalog = read_json("artifacts/source_summary.json")
if not commits:
    raise ValueError("No committed full-source dates")
commits.sort(key=lambda c: c["day"])
days = [c["day"] for c in commits]
if len(set(days)) != len(days) or any(c["source_revision"] != catalog["revision"] for c in commits):
    raise AssertionError("Duplicate days or changed source revision")
dates = [date.fromisoformat(d) for d in days]
if any(b - a != timedelta(days=1) for a, b in zip(dates, dates[1:])):
    raise AssertionError("Rolling-row window requires consecutive dates")
daily = [{"day": date.fromisoformat(c["day"]), "impressions": c["profile"]["impressions"], "clicks": c["profile"]["clicks"]} for c in commits]
features = [{**r, "day": date.fromisoformat(str(r["day"]))} for c in commits for r in c["features"]]
missingness = [{"day": c["day"], "column": column, "missing_count": c["profile"][column + "__missing"],
    "impressions": c["profile"]["impressions"], "missing_rate": c["profile"][column + "__missing"] / c["profile"]["impressions"]}
    for c in commits for column in NUMERIC + CATEGORICAL]
out = root / "analytics"
out.mkdir(exist_ok=True)
with duckdb.connect() as con:
    con.register("daily", pa.Table.from_pylist(daily))
    con.register("features", pa.Table.from_pylist(features))
    con.register("missingness", pa.Table.from_pylist(missingness))
    con.sql("SELECT * FROM daily ORDER BY day").write_parquet(str(out / "daily.parquet"))
    con.sql("SELECT * FROM features ORDER BY day, feature, value_key").write_parquet(str(out / "feature_daily.parquet"))
    for query in sorted(Path("queries").glob("*.sql")):
        frame = con.execute(query.read_text()).df()
        frame.to_csv(out / (query.stem + ".csv"), index=False)
    quality = con.sql("""SELECT "column", sum(missing_count)::BIGINT AS missing_count,
        sum(missing_count)::DOUBLE / sum(impressions) AS missing_rate
        FROM missingness GROUP BY "column" ORDER BY missing_rate DESC""").df()
    quality.to_csv(out / "missingness.csv", index=False)
write_json(out / "summary.json", {"source_revision": catalog["revision"], "days": days,
    "complete_24_days": days == [d["day"] for d in catalog["days"]],
    "impressions": sum(r["impressions"] for r in daily), "clicks": sum(r["clicks"] for r in daily),
    "compressed_source_bytes": sum(c["declared_compressed_input_bytes"] for c in commits),
    "file_count": sum(c["source_file_count"] for c in commits),
    "scope": "Exact complete-date input statistics; SQL windows over distributed Spark aggregates",
    "independent_raw_verification": "See independent_summary.json; these SQL windows are not a second raw scan"})
print({"days": len(days), "rows": sum(r["impressions"] for r in daily), "query_files": len(list(Path("queries").glob("*.sql")))})
