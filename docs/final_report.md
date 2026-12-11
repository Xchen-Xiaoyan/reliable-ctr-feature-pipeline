# Reliable historical CTR features for an ad ranking team

Xiaoyan Chen. Results reviewed December 4, 2026.

## Business question

An ad ranking team compares candidate models using past impressions and subsequent clicks. It needs historical category statistics that remain reproducible through retries, daily updates and serving. Double-counted records change a feature's value. Partially published aggregates expose inconsistent denominators. Same-day click labels leak future information into an experiment. A trustworthy offline comparison therefore depends on feature-pipeline correctness as well as model quality.

The project asks whether a distributed pipeline can produce reproducible historical CTR features across the complete public dataset, and whether these features improve a future-date click-ranking model. Reliability means exact count agreement between engines, strictly earlier-date history, serving visibility through commit markers and a verified restart from a completed stream checkpoint. A good answer gives the team a defensible basis for selecting features for further evaluation.

## Source and scale

The official Criteo click-log release contains a binary click label, 13 integer fields and 26 categorical fields. The publisher anonymizes categorical values and withholds their meanings. Both classes were subsampled at different rates. Reported CTR and model probabilities therefore describe the released data. Causal revenue effects and production calibration would require additional evidence. The dataset card declares CC BY-NC-SA 4.0. [Official dataset card](https://huggingface.co/datasets/criteo/CriteoClickLogs), [publisher description](https://ailab.criteo.com/download-criteo-1tb-click-logs-dataset/).

The run pins revision `e11d69ae913b16cdd7387706a2133def0fdc6ced`. Its source catalog lists 24 date partitions, 6,027 Parquet files and 275,914,326,123 compressed bytes. Every file passes size and Parquet checks, with source SHA-256 verification. Distributed scans observe 4,373,472,329 impressions and 144,639,106 clicks. That source volume substantially exceeds the RAM of the participating machines. The project uses distributed Spark and an ordered historical file stream.

## Architecture and data model

Private GCS holds immutable source files, per-date batch commits, sampled model input, stream checkpoints and stream batch markers. Dataproc Spark scans the full date partitions and computes daily counts, feature counts, missingness and numeric extrema. Spark's full-input Observation precedes Bernoulli sampling. PyArrow decodes the raw label columns and DuckDB independently calculates counts for every input file. Structured Streaming consumes complete dates sequentially and compares its aggregates with batch output. A Cloud Run idempotent publisher sends committed stream records to managed MongoDB Atlas. The Streamlit demo issues live Atlas queries and compares results against DuckDB SQL.

Spark, MongoDB Atlas and DuckDB each perform a distinct processing, serving or verification role. GCS and Dataproc execute the large-data processing in Google Cloud. Atlas runs as a managed cloud database. The publisher and authenticated demo interface run in Cloud Run. Execution ctr-final-serving-zznph succeeded on December 4, verifying all 24 dates and 1,736 feature keys from GCS committed stream records. Two live cloud UI queries also matched DuckDB on 24 daily rows and 55 historical values. Secret Manager supplies the URI and a temporary single-IP Atlas rule admits static VPC egress. README contains the architecture diagram and executable entry points.

Daily aggregates have source-date grain. Feature aggregates have date, feature name and JSON-encoded value grain. Serving adds run and batch identity. Counts use 64-bit integers. Daily documents store `day`, `impressions`, `clicks`, `_id`, `run_id`, `batch_id` and scope. Feature documents add `feature` and `value_key`. `_id` is a deterministic SHA-256 over the run, batch and aggregate key. The separate `committed_batches` collection exposes a batch after both aggregate collections finish. Run/date and run/feature/date/value indexes support cutoff lookups.

Raw data lacks a dependable unique exposure ID. The pipeline preserves exposure rows and records file lineage. An identical anonymous feature vector can occur for multiple legitimate exposures. JSON value encoding distinguishes null from actual strings. C6, C9 and C13 supply compact serving dimensions. For a March 8 prediction, a historical lookup ends on March 7.

## EDA and design implications

### Data shape and profiling scope

| Dimension | Observed scope |
|---|---|
| Impressions / clicks | 4,373,472,329 / 144,639,106 |
| Source partitions / files | 24 consecutive dates / 6,027 Parquet files |
| Row schema | Binary click label, 13 numeric and 26 anonymous categorical predictors |
| Full-input profiling | Daily counts, all 39 missing counts, numeric extrema and C6/C9/C13 category counts |
| Sample estimates | Numeric quantiles on 4,366,393 Bernoulli-sampled rows; Spark rank error 0.01 |

The plots below use committed aggregate evidence, not synthetic or illustrative observations. Source tables and a reproduction command follow the figures.

### Daily traffic and click rate

Daily released-data CTR ranges from 3.1647% on February 21 to 3.5311% on March 5. Daily volume ranges from 142,061,091 to 204,846,845 impressions. A weighted preceding-seven-day rate captures the historical reference. Date variation motivates chronological validation and daily refreshes.

![Daily impression volume and released-data CTR over all 24 dates](figures/daily_volume_ctr.png)

The daily volume/CTR correlation is approximately -0.887. This descriptive association does not establish causation. **Design implication:** evaluate on later dates using the 18/3/3-date split, retain date lineage and compute weighted historical rates rather than randomly mixing dates.

### Missing values and numeric extremes

I5 and I11 each have 1,784,674,568 missing values, or 40.8068% of source rows. Their equal marginal rates do not establish row-level co-missingness. The largest daily completeness change for these fields is about 2.985 percentage points on March 9. Numeric I1 has a sampled median of 8, approximate sampled p95 of 95 and full-data maximum of 65,535. The model uses signed log1p and separate missing indicators. Quantiles use 4,366,393 sampled rows with Spark rank error 0.01. Full-data minima, maxima, missingness and counts use all input records.

![Twelve highest full-input missing rates and daily missingness in I5 and I11](figures/missingness.png)

**Design implication:** preserve missingness as explicit model indicators and monitor completeness by date. The chart shows the twelve highest missing rates; the [complete table](../artifacts/final_evidence/analytics/missingness.csv) covers all 39 predictors.

![Numeric median and p95 sample estimates against full-input minimum and maximum for all thirteen fields](figures/numeric_tails.png)

Across the 13 numeric fields, maxima extend far beyond typical sampled values. I12 reaches 35,081,696, compared with a sampled median of 2,884 and p95 of 79,064. I8 includes -1. These are recorded extremes, not established data errors. **Design implication:** signed log1p compresses the dynamic range while preserving sign; the pipeline retains valid rows rather than deleting them solely for large values. This quantile-and-range plot summarizes distribution shape; it is not a raw-value histogram or an estimate of the frequency of extremes.

### Category concentration and click-rate associations

The largest C6 value represents 86.9171% of impressions. The largest C9 and C13 values represent 46.7171% and 37.8224%. This concentration motivates weighted rates and minimum-volume filters when interpreting category associations. The C6 high-volume values have released-data CTRs of about 3.526% and 1.854%, demonstrating predictive association without exposing their business meaning.

![Category traffic concentration and released-data CTR for high-volume C6 hashes](figures/category_structure.png)

**Design implication:** smooth prior-date category CTRs to reduce instability for low-volume values. Anonymous hashes support statistical associations, but cannot establish which business segments caused those associations. The small incremental model gain is evaluated separately below.

### Distribution change over time

The largest adjacent-date distribution change occurs for C9 on March 10, with total variation distance 0.16037. The SQL computes half the sum of absolute changes in category shares. It explicitly fills missing date/key combinations with zero counts, so a disappearing category contributes to drift. This supports distribution monitoring alongside aggregate CTR monitoring.

![Adjacent-date category distribution drift for C6, C9 and C13, with test dates shaded](figures/category_drift.png)

**Design implication:** monitor category mix during evaluation and serving. The largest C9 shift falls within the held-out test dates; the plot alone does not attribute any model-performance change to that shift.

### Reproduce the figures

```bash
pip install -r requirements-eda.txt
python scripts/plot_eda.py
```

The renderer reads [daily counts](../artifacts/final_evidence/analytics/daily_drift.csv), [missingness](../artifacts/final_evidence/analytics/missingness.csv), [daily missingness](../artifacts/final_evidence/analytics/missingness_drift.csv), [numeric profiles](../artifacts/final_evidence/analytics/numeric_profile.csv), [category concentration](../artifacts/final_evidence/analytics/feature_concentration.csv), [pooled category CTR](../artifacts/final_evidence/analytics/pooled_feature_lift.csv) and [distribution drift](../artifacts/final_evidence/analytics/feature_distribution_drift.csv). Those compact results originate from the full-data Spark aggregates, except the numeric quantiles, whose sample scope is explicit above. No source impressions or cloud credentials are needed to regenerate these figures.

## Query evidence

Six SQL files implement weighted rolling CTR, strict historical lookup, feature-distribution drift, concentration, missingness drift and pooled category lift. They use joins, grouping, lag, ranking and cumulative or preceding windows. Two MQL pipeline files implement committed-run daily totals and a cutoff feature lookup. Each query has recorded output under `artifacts/final_evidence`.

For the live comparison on December 4, Atlas and DuckDB agree on all 24 daily rows. A C9 lookup through March 7 returns 55 qualifying values, with exact impression and click counts agreeing in MQL and SQL. Recorded query times were approximately 0.026 and 0.030 seconds respectively. These observations cover single queries over compact aggregates. The UI supports daily-total and historical-feature queries with MQL-to-SQL comparisons.

The independent raw-label check supplies a separate correctness boundary. Analytical SQL over Spark aggregates supports analysis, while PyArrow plus DuckDB counts over each original file independently verify source totals.

## Reliability and recovery

Exact totals agree across Spark and the independent raw-label scan for all 6,027 files. Ordered streaming matches batch daily and selected feature aggregates across all 24 dates. Atlas matches 24 daily aggregates and all 1,736 date-feature-value keys from the committed stream.

The actual completed-checkpoint restart leaves 24 committed batches before and after restart. Deterministic replacement upserts preserve document identity. Commit markers prevent readers from observing incomplete batches. The supported serving model uses a single writer for each run. Regression tests verify that modifying labels on a date leaves history features for that same date unchanged.

The recorded run retained failed attempts. A connection reset interrupted ingress in an earlier generation. Bounded transfer and phase retries resumed from verified files and date commits. A later transfer returned an unexpected file size, causing the integrity check to reject the attempt. The phase retry succeeded. Forced failure during an Atlas multi-collection update and concurrent-writer stress remain future reliability experiments.

## Model study

The full scan generates a Bernoulli sample with probability 0.001 and seed 32030. It contains 4,366,393 rows spanning all 24 dates. Training uses the first 18 dates and 3,315,449 rows, validation the next 3 dates and 491,651 rows, and testing the final 3 dates and 559,293 rows. Full-input aggregates and independent source-count checks retain the complete dataset scope.

The model hashes all 26 categorical fields into 32,768 dimensions and uses signed-log numeric values plus missing indicators. The historical variant adds three smoothed prior-date CTR features. Smoothing uses alpha 50 with a prior global rate, and a fixed 0.03 cold-start prior. At each evaluation date, history can include preceding evaluation dates whose labels have already been revealed. Model coefficients stay fitted on training dates. LR uses fixed regularization 0.01 and 20 iterations.

| Model | Validation AUC | Validation log loss | Test AUC | Test log loss |
|---|---:|---:|---:|---:|
| Constant full-training rate | 0.50000 | 0.149307 | 0.50000 | 0.144636 |
| Logistic regression | 0.72891 | 0.137065 | 0.73209 | 0.132578 |
| LR with prior CTR | 0.72923 | 0.137045 | 0.73254 | 0.132551 |

The LR models improve ranking and log loss against the constant reference. Historical CTR adds approximately 0.000451 test AUC and reduces test log loss by about 0.0000277. This incremental gain is small. AUC uses the Spark evaluator with 1,000 bins. Confidence intervals and online outcomes are unavailable. The defensible decision is further evaluation of historical features before production deployment.

## Performance and resource use

The bounded cluster uses an N2 high-memory two-vCPU master and three N2 standard two-vCPU workers, for eight total vCPUs. Six executor IDs execute tasks. Six-date job chunks preserve completed-date markers. Cluster generations have a four-hour maximum age and a 20-minute idle timeout. The successful remote controller execution lasts about five hours nineteen minutes, including cluster creation, source staging, checks and later phases.

Nine full-run Spark applications record 406,842,416,693 task input bytes, including repeated scans and failed attempts. The initial full-day baseline adds 15,129,042,220 reported input bytes and earlier debugging resource use. The optimized first-day scan takes 543.32 seconds. The earlier 1,678.05-second baseline performs additional full-input approximate EDA, so their runtime difference does not establish a controlled same-query speedup.

Cluster cleanup evidence records removal of the owned Dataproc clusters. Raw source and replay copies were retained in GCS. The authenticated Cloud Run demo and its serving network were retained separately; cluster cleanup does not establish that every cloud resource was removed.

## Conclusions

The pipeline meets its tested engineering conditions across the complete source release. It supplies prior-date aggregate features, reproducible count checks, ordered historical updates and verified Atlas query results. The ranking team can use this foundation to reproduce feature experiments and detect traffic or completeness changes.

The measured model benefit from the selected historical CTR features is limited. Additional history features, confidence intervals and an online experiment would help the team decide whether the incremental complexity is justified. Anonymous fields, class-dependent sampling and the absence of online outcomes constrain the business interpretation.
