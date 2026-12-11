---
name: ctr-feature-pipeline
description: Project-specific workflow for reliable historical CTR feature generation and evidence review.
---

# CTR feature pipeline workflow

This file documents the engineering workflow on December 4, 2026. It complements AGENTS.md. The source scripts implement the data pipeline.

1. Inspect the revision-pinned source inventory and all existing completed-date commits.
2. Stage each source file with size, SHA-256 and footer checks. Reuse only verified existing objects.
3. Run distributed full-data profiles and compact feature aggregation. Generate the Bernoulli model sample after the full-input Observation.
4. Compare daily counts against PyArrow-decoded raw labels queried by DuckDB.
5. Publish full dates in chronological order to Structured Streaming, preserve the checkpoint and compare committed aggregates against batch.
6. Publish committed aggregates to Atlas through deterministic upserts. Compare daily and every feature key. Run the recorded MQL and compare with SQL.
7. Run the chronological sampled model study. Interpret historical features using strictly earlier dates.
8. Build compact evidence and analytical query outputs. Keep the public release limited to code and public-benchmark aggregate evidence.
9. Review the application and query results. Preserve the distinction between measured results, sample estimates and future work.
10. Assemble the release materials and inspect them for private files.
