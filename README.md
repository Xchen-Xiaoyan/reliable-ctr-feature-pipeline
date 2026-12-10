# Reliable CTR feature pipelines

Xiaoyan Chen, ADSP 32030 final project.

An ad ranking team needs historical click-through-rate features that it can reproduce before deciding which features deserve a future ranking experiment. Duplicate counts, partial updates and labels from the prediction date can distort that decision. This project measures reliability through cross-engine count agreement, strictly prior-date feature construction, committed serving batches and completed-checkpoint recovery.

## Completed results

The cloud pipeline processed every date in the pinned Criteo release, covering 6,027 Parquet files, 275,914,326,123 compressed bytes, 4,373,472,329 impressions and 144,639,106 clicks. Independent PyArrow plus DuckDB reads of every source label file agree with Spark. Historical Structured Streaming replay agrees with batch aggregates across 24 dates. MongoDB Atlas serves the resulting 24 daily records and 1,736 date-feature-value keys, with exact count comparisons passing on December 4, 2026.

The 0.1% Bernoulli sample produced during the full-input scan contains 4,366,393 rows. A chronological 18/3/3-date split gives test AUC 0.73209 for logistic regression and 0.73254 with prior CTR features. The incremental gain is small. Released-data CTR and model probabilities reflect publisher sampling.

## Architecture

```mermaid
flowchart LR
    HF[Official pinned Criteo Parquet] --> GCS[Private GCS date partitions]
    GCS --> SP[Spark on Dataproc]
    GCS --> DD[Independent PyArrow and DuckDB label checks]
    SP --> BA[Daily and feature aggregates]
    GCS --> SS[Ordered Spark Structured Streaming]
    SS --> CM[Committed stream aggregates in GCS]
    CM --> BR[Cloud Run idempotent publisher]
    BR --> AT[MongoDB Atlas]
    AT --> UI[Private Cloud Run Streamlit demo]
    BA --> SQL[DuckDB analytical windows]
    SQL --> UI
    SP --> ML[Chronological Spark ML study]
    ML --> UI
```

Spark performs distributed full-input scans, replay and modelling. DuckDB independently verifies raw-label counts and runs analytical SQL over compact aggregates. Atlas serves documents by run, feature and cutoff date. These are the three course platforms. GCS and Dataproc run in Google Cloud, and Atlas is a managed cloud database. The publisher and authenticated demo UI run in Cloud Run. The December 4 cloud execution verified 24 dates and all 1,736 feature keys; live MQL and DuckDB agree on 24 daily rows and 55 historical values. See artifacts/final_evidence/cloud_serving/. Replay publishes historical files in date order.

## Run the included results and demo

Python 3.11 or 3.12 is supported. The full cloud run used Spark 3.5.3 on Dataproc. Local Spark checks use Spark 3.5.7 and Java 17 on Ubuntu/WSL.

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt -r requirements-cloud.txt
streamlit run app.py --server.address 127.0.0.1 --server.port 8510
```

The committed `artifacts/final_evidence` folder contains compact public-benchmark aggregates and recorded results, so charts and SQL-result browsing work immediately after setup. Live Atlas queries require a privately configured `CTR_MONGODB_URI` and `CTR_MONGODB_DATABASE=ctr_final_full`, plus an allowed network address. The UI labels recorded evidence and live-query outcomes explicitly. The URI belongs in the process environment or an existing private env file referenced by `CTR_ATLAS_ENV_FILE`.

## Re-run the SQL analyses

```bash
# Use the included full-run commits to regenerate all six SQL results.
python scripts/analyze_full_results.py --input-dir artifacts/final_evidence
# Re-run live MQL and independently compare results using DuckDB.
export CTR_MONGODB_DATABASE=ctr_final_full
python scripts/with_atlas.py --env-file /private/path/atlas.env --module ctr.final_queries
```

`queries/` contains six SQL files and two executable MQL pipeline examples. The MQL files record the demonstrated aggregate run identity. `ctr.final_queries` regenerates them from the current committed run. SQL uses only supplied aggregate inputs. The source-label verification has its own evidence and runner.

| Query | Technical work and purpose |
|---|---|
| daily_drift.sql | Lag and an impression-weighted preceding-seven-day window |
| historical_feature_lookup.sql | Date/key grid, left join, preceding windows and smoothing |
| feature_distribution_drift.sql | Zero-filled date/key distributions and total variation distance |
| feature_concentration.sql | Ranking, shares and cumulative coverage |
| missingness_drift.sql | Per-column lag and ranking changes in missingness |
| pooled_feature_lift.sql | Pooled category associations against the released-data baseline |
| atlas_daily_totals.mql.json | Match committed batches, group daily totals and sort |
| atlas_historical_lookup.mql.json | Cutoff filtering, grouping, minimum volume and weighted CTR |

## Data model

| Layer | Grain / key | Principal columns and decision |
|---|---|---|
| Source catalog | Revision plus source file path | Day, bytes, SHA-256 and footer rows establish input coverage |
| Raw Parquet | One impression with source-day lineage | `label`, `integer_feature_1..13`, `categorical_feature_1..26` feed profiling and models |
| Daily aggregate | Source date | `impressions`, `clicks` support weighted CTR and drift windows |
| Feature aggregate | Date, feature, JSON-encoded value | `impressions`, `clicks` support historical lookup and distribution monitoring |
| `daily_batches` | Run, batch, date | Deterministic SHA-256 `_id`, run ID, batch ID and counts |
| `feature_batches` | Run, batch, date, feature, encoded value | Same identity contract, feature and value key |
| `committed_batches` | Run and batch | Visibility marker after both collections complete |
| Model results | Model and evaluation split | Rows, AUC, log loss, sample definition and date boundaries |

Counts use 64-bit integers. JSON serialization preserves null versus actual string values. Raw feature vectors have no dependable unique impression ID, so the pipeline preserves all exposures and uses source-path lineage. Atlas indexes cover run/date and run/feature/date/value. Daily queries group the selected committed run. A March 8 prediction uses history through March 7.

## Full cloud reproduction

This sequence creates temporary compute and requires the existing trial project, a private bucket, an authenticated official Cloud SDK and the source catalog. Review `ctr/gcp.py` for project/bucket names and the bounded eight-vCPU cluster configuration before using another account. Keep the account on its free trial as required by the course.

```bash
python scripts/launch_full_cloud.py
# Adopt the returned pilot job. This controller manages the remaining phases.
python scripts/run_full_workflow.py --pilot-job PILOT_JOB_ID --skip-atlas
python scripts/full_cloud_status.py
python scripts/verify_full_cloud.py
export CTR_MONGODB_DATABASE=ctr_final_full
python scripts/with_atlas.py --env-file /private/path/atlas.env --module ctr.full_serving
python scripts/analyze_full_results.py
python scripts/with_atlas.py --env-file /private/path/atlas.env --module ctr.final_queries
python scripts/build_final_evidence.py
```

The historical completed run uses fixed GCS output contracts. Its durable per-date and per-batch commits allow retries to reuse verified work. A fresh experimental run needs separate output prefixes or a fresh bucket. Changing data under an existing checkpoint identity is rejected. The Cloud Run controller used the project service identity through ADC. Source access tokens and Atlas credentials stayed in their private stores.

Full-source scans precede the 0.1% Bernoulli sampling step. C6, C9 and C13 supply full-input historical aggregates. ML hashes all 26 categorical fields into 32,768 dimensions, adds signed-log numeric values and missing indicators, and compares a constant baseline with two LR variants. Fixed regularization 0.01 and 20 iterations avoid test-based tuning. Walk-forward history reveals each date only after prediction. The professor accepted sampled model evaluation after reviewing full-data pipeline evidence.

## Checks and limitations

```bash
python -m pytest -q tests/test_cloud_stage.py tests/test_event_metrics.py
CTR_TEST_SPARK=1 python -m pytest -q
```

The included tests cover source transfer verification and bounded retries, Spark event metrics, full-input Observation before sampling, compact-key equivalence and prior-date feature boundaries. Exact full-source results live in `artifacts/final_evidence/independent_summary.json`, `atlas_verification.json`, `queries/verification.json` and `restart_verification.json`.

The checkpoint test restarts a completed replay. Crash-during-write stress and concurrent writers remain future work. MQL timing is a single-query observation. AUC uses 1,000 bins and has no uncertainty interval. Numeric quantiles and most categorical-cardinality estimates use the disclosed model sample. Anonymous fields limit business interpretation. An online experiment and production probability calibration would be needed before using the model operationally.

## Evidence and cost

`docs/final_report.md` connects the business question to EDA, the model and reliability results. `AGENTS.md` and `skills/SKILL.md` document engineering controls and AI assistance.

Nine full-run Spark applications report 406,842,416,693 task input bytes, including repeated scans and failed attempts. The unique compressed source volume is 275,914,326,123 bytes. Source ingress, server-side replay copies, task I/O and billed traffic measure different work. Completed cluster cleanup receipts are included under `artifacts/final_evidence/resources`. Source and replay storage remain in the private bucket. Settled billing still needs reconciliation.


## Sources and rights

The publisher describes anonymous count/categorical fields, chronological ordering and unequal class subsampling. The official Hugging Face dataset card states CC BY-NC-SA 4.0. Source bytes and row counts in this repository come from the pinned inventory and measured run. Raw impressions are excluded from Git and the materials ZIP.

- [Official Criteo dataset](https://huggingface.co/datasets/criteo/CriteoClickLogs)
- [Criteo dataset description](https://ailab.criteo.com/download-criteo-1tb-click-logs-dataset/)
- [Spark Structured Streaming](https://spark.apache.org/docs/3.5.7/structured-streaming-programming-guide.html)
- [Canvas final submission](https://canvas.uchicago.edu/courses/73379/assignments/911690)


## Billing report reviewed December 4

The shared course billing account reports $14.80 usage for November 1–30, offset by $14.80 of credits/savings, yielding $0.00 net cost. The displayed remaining trial credit is $255.98. Cloud Storage accounts for $9.97, Compute Engine $3.49, Cloud Run $0.42 and networking $0.17. The same account includes other coursework, including Composer and Vertex AI. These account-level figures provide budget context. Individual CTR-run attribution remains unresolved. The account remains on the free trial. Evidence is recorded in artifacts/final_evidence/billing_summary.json.
