"""Final demo app. Run from the repository using Streamlit."""
import os
from pathlib import Path

import duckdb
import pandas as pd
import streamlit as st

from ctr.common import mongo_database, read_json
from ctr.serving import committed_ids, daily_pipeline, feature_pipeline

ROOT = Path(__file__).resolve().parent
ART = ROOT / "artifacts/final_evidence"
if not ART.exists():
    ART = ROOT / "artifacts/full_cloud"

st.set_page_config(page_title="CTR Feature Pipeline", layout="wide")
st.title("Reliable CTR features for ad ranking")
st.write("Can an ad ranking team reproduce historical features at scale and improve future click ranking?")

private_env = os.environ.get("CTR_ATLAS_ENV_FILE")
if private_env:
    for line in Path(private_env).read_text(encoding="utf-8-sig").splitlines():
        line = line.strip().removeprefix("export ")
        if line and not line.startswith("#") and "=" in line:
            key, value = line.split("=", 1)
            if key.strip() in ("MDB_URI", "MONGODB_URI", "CTR_MONGODB_URI"):
                os.environ.setdefault("CTR_MONGODB_URI", value.strip().strip('"').strip("'"))
os.environ.setdefault("CTR_MONGODB_DATABASE", "ctr_final_full")

if not (ART / "commits.json").exists():
    st.info("Retrieve the full-run evidence or run the cloud workflow described in README.")
    st.stop()

commits = read_json(ART / "commits.json")
model = read_json(ART / "model_metrics.json")
atlas = read_json(ART / "atlas_verification.json")
n = sum(c["profile"]["impressions"] for c in commits)
clicks = sum(c["profile"]["clicks"] for c in commits)
a, b, c, d = st.columns(4)
a.metric("Source dates", f"{len(commits)} / 24")
b.metric("Impressions", f"{n:,}")
c.metric("Compressed source", f"{sum(x['declared_compressed_input_bytes'] for x in commits)/1e9:.2f} GB")
d.metric("Released-data CTR", f"{clicks/n:.3%}")
st.caption("Publisher sampling rates differ for clicks and non-clicks. Rates and model probabilities describe the released data.")

trends, quality, models, queries, evidence = st.tabs(["Traffic and drift", "Data quality", "Model comparison", "SQL and Atlas demo", "Validation"])
with trends:
    daily = pd.read_csv(ART / "analytics/daily_drift.csv")
    st.subheader("Daily CTR and the preceding seven days")
    st.line_chart(daily.set_index("day")[["sample_ctr", "prior_7_day_sample_ctr"]])
    st.subheader("Daily impressions")
    st.bar_chart(daily.set_index("day")[["impressions"]])
    st.write("Time variation supports a chronological evaluation and features computed before each scoring date.")
    drift = pd.read_csv(ART / "analytics/feature_distribution_drift.csv")
    st.subheader("Changes in anonymous feature distributions")
    st.line_chart(drift.pivot(index="day", columns="feature", values="total_variation_distance"))
    st.caption("Total variation distance compares consecutive daily distributions. A value of zero means identical shares.")
    st.dataframe(pd.read_csv(ART / "analytics/feature_concentration.csv"), hide_index=True)
with quality:
    missing = pd.read_csv(ART / "analytics/missingness.csv")
    st.subheader("Full-data missingness")
    st.bar_chart(missing.head(10).set_index("column")[["missing_rate"]])
    st.write("I5 and I11 each have 40.8% missing values. Numeric preprocessing uses signed log1p and a missing indicator.")
    st.subheader("Numeric tails")
    st.dataframe(pd.read_csv(ART / "analytics/numeric_profile.csv"), hide_index=True)
    st.caption("Min and max cover all source rows. Quantiles use the 0.1% Bernoulli sample with Spark rank error 0.01.")
    st.subheader("Largest daily changes in missingness")
    changes = pd.read_csv(ART / "analytics/missingness_drift.csv")
    st.dataframe(changes.assign(absolute_change=changes.rate_change.abs()).sort_values("absolute_change", ascending=False).head(12), hide_index=True)
with models:
    st.subheader("Chronological evaluation")
    st.write(f"{model['total_sample_rows']:,} sampled rows. Training uses 18 dates, validation 3 dates and testing 3 dates.")
    metrics = pd.DataFrame(model["metrics"])
    st.dataframe(metrics[["model", "split", "rows", "auc", "log_loss"]], hide_index=True)
    st.write("Historical CTR adds about 0.00045 test AUC to LR. The incremental improvement is small and has no confidence interval.")
    st.caption("The full-data scan produced the sample. Historical CTR uses complete prior-date aggregates. Walk-forward evaluation reveals labels after each date.")
    st.write("Conclusion for the ranking team: validated feature generation supports repeatable experiments. These results support further evaluation of historical CTR features before deployment.")
with queries:
    query_names = sorted(p.stem for p in (ROOT / "queries").glob("*.sql"))
    selected = st.selectbox("SQL analysis", query_names)
    st.code((ROOT / "queries" / (selected + ".sql")).read_text(), language="sql")
    st.dataframe(pd.read_csv(ART / "analytics" / (selected + ".csv")), hide_index=True)
    st.subheader("Query MongoDB Atlas")
    kind = st.radio("MQL example", ["Daily totals", "Historical feature lookup"], horizontal=True)
    feature = st.selectbox("Feature", ["categorical_feature_6", "categorical_feature_9", "categorical_feature_13"])
    cutoff = st.selectbox("History through date", [c["day"] for c in commits], index=20)
    st.caption("For scoring the next date, history must end before that date.")
    if st.button("Run live MQL and compare with DuckDB"):
        db = None
        try:
            db = mongo_database()
            run_id = atlas["run_id"]
            batches = committed_ids(db, run_id)
            if kind == "Daily totals":
                pipeline = daily_pipeline(run_id, batches)
                result = list(db.daily_batches.aggregate(pipeline))
                with duckdb.connect() as con:
                    expected = con.execute("SELECT day::VARCHAR, impressions, clicks FROM read_parquet(?) ORDER BY day", [str(ART / "analytics/daily.parquet")]).fetchall()
            else:
                pipeline = feature_pipeline(run_id, batches, feature, cutoff)
                result = list(db.feature_batches.aggregate(pipeline))
                with duckdb.connect() as con:
                    expected = con.execute("SELECT value_key, sum(impressions)::BIGINT AS n, sum(clicks)::BIGINT FROM read_parquet(?) WHERE feature=? AND day<=CAST(? AS DATE) GROUP BY value_key HAVING sum(impressions)>=100 ORDER BY n DESC LIMIT 100", [str(ART / "analytics/feature_daily.parquet"), feature, cutoff]).fetchall()
            actual = [(r["_id"], r["impressions"], r["clicks"]) for r in result]
            st.code(pipeline, language="json")
            if actual == expected:
                st.success(f"Live Atlas and DuckDB agree on {len(actual)} rows.")
            else:
                st.error("Live Atlas and DuckDB results differ. Inspect the selected run before using these results.")
            st.dataframe(pd.DataFrame(result), hide_index=True)
        except Exception as exc:
            st.error(f"Live query unavailable ({type(exc).__name__}). Check private credentials and Atlas network access.")
        finally:
            if db is not None:
                db.client.close()
    with st.expander("Recorded MQL verification"):
        st.json(read_json(ART / "queries/verification.json"))
with evidence:
    st.write("Reliability means exact cross-engine counts, prior-date feature boundaries, committed serving batches and repeatable checkpoint recovery.")
    for title, file in [("Independent raw-file counts", "independent_summary.json"), ("Full-source Atlas check", "atlas_verification.json"), ("Checkpoint restart", "restart_verification.json"), ("Processing and model phases", "workflow_status.json")]:
        with st.expander(title):
            st.json(read_json(ART / file))
    st.caption("The replay uses historical daily files. The completed-checkpoint test covers restart after completion. Concurrent writers and crash-during-write stress tests remain future work.")