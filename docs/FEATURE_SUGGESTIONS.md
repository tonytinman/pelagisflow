# NovaFlow — Potential Feature Suggestions

This document captures potential new features for the NovaFlow framework. Each suggestion is grounded in the current architecture and aimed at filling genuine gaps or unlocking new use cases.

---

## 1. Streaming Pipeline Support

**Problem**: NovaFlow is currently batch-only. Many real-world ingestion needs involve near-real-time data from Kafka, Event Hubs, or Kinesis.

**Suggestion**: Introduce a `StreamingPipeline` type alongside the existing batch pipeline. It would reuse the same contract format and stage composition but run via Spark Structured Streaming.

Key additions:
- `StreamReader` supporting Kafka, Event Hubs, and Delta Change Data Feed as sources
- Trigger configuration (`processingTime`, `availableNow`, `continuous`) in the contract's `customProperties`
- Streaming-safe writer adaptations (append-only, micro-batch checkpointing)
- Watermarking and late-arrival handling configurable per contract

This would keep the declarative, contract-driven model intact while extending the framework to streaming workloads.

---

## 2. Incremental / CDC Processing

**Problem**: The current readers load full datasets. For large tables this is expensive and slow. Change Data Capture (CDC) patterns are common in production ingestion.

**Suggestion**: Add incremental processing support to the ingestion pipeline.

Key additions:
- `IncrementalReader` that reads only new/changed rows since the last successful run, using high-watermark tracking stored in a framework metadata table
- Support for CDC sources: Delta Change Data Feed, Debezium output, and source-system timestamp-based deltas
- Watermark state table (`nova_framework.watermarks`) to persist the last processed offset or timestamp per pipeline
- Contract-level `incrementalConfig` block for specifying the watermark column and strategy

This would dramatically reduce compute costs for high-volume ingestion pipelines.

---

## 3. Automated Data Profiling

**Problem**: The DQ engine validates data against rules defined by engineers, but there is no automated way to understand the statistical shape of the data or detect when it drifts unexpectedly.

**Suggestion**: Add a `ProfilingStage` that generates a statistical profile of any DataFrame passing through the pipeline.

Key additions:
- Per-column statistics: null rate, distinct count, min/max/mean/stddev, value frequency distribution
- Schema-level summary: row count, size estimate, partition count
- Profile stored to `nova_framework.profiles` Delta table for historical comparison
- Drift detection: flag when a column's null rate or distribution deviates more than a configurable threshold from its historical baseline
- Contract opt-in via `customProperties.enableProfiling: true`

Profiling results would surface in the existing observability dashboard.

---

## 4. Schema Evolution & Compatibility Checks

**Problem**: Schema changes in upstream sources can silently break pipelines or corrupt tables. There is currently no automated guard against incompatible schema changes.

**Suggestion**: Add schema compatibility enforcement as a first-class framework concern.

Key additions:
- On pipeline start, compare the contract schema against the current live schema of the target Delta table
- Classify changes as: `COMPATIBLE` (additive columns), `BREAKING` (type changes, removals), or `UNKNOWN`
- Configurable enforcement modes: `warn`, `fail`, or `auto-migrate` (for additive changes only)
- Schema history log written to `nova_framework.schema_history`
- Contract-level `schemaEvolution` policy field that overrides the framework default

This prevents silent data corruption while giving teams control over how strictly schema changes are policed.

---

## 5. Pipeline-Level SLA Tracking

**Problem**: There is no mechanism to assert that a pipeline must complete within a certain time window or that output data must be fresher than a given threshold.

**Suggestion**: Add SLA definitions to the data contract and enforcement logic to the orchestrator.

Key additions:
- Contract-level `sla` block specifying:
  - `maxDurationSeconds`: fail/alert if the pipeline exceeds this
  - `maxDataAgeDays`: fail/alert if the most recent record in the output is older than this
  - `expectedRunFrequency`: for detecting missed runs
- SLA evaluation step at the end of every pipeline run
- SLA breaches written to `nova_framework.sla_violations` with full context
- Integration with the existing telemetry/alerting layer to emit SLA breach events

---

## 6. Transformation Testing Framework

**Problem**: There is no standardized way to unit-test custom transformations. Engineers write ad-hoc tests with varying quality and coverage.

**Suggestion**: Provide a lightweight testing harness as part of the framework so transformation tests are consistent and easy to write.

Key additions:
- `TransformationTestCase` base class that sets up a local Spark session, provides fixture DataFrame helpers, and asserts output schema + row counts
- Contract-aware test runner: point it at a contract and a fixture file, and it executes the transformation against synthetic data
- Fixture format: small CSV/JSON files placed alongside the transformation module
- CLI command: `novaflow test --contract customer_summary --fixture fixtures/customer.csv`
- Test results compatible with pytest output for CI integration

This lowers the bar for writing good transformation tests and makes quality a framework concern rather than a team-by-team decision.

---

## 7. Data Contract Linting & Validation CLI

**Problem**: Contract YAML files are manually authored and errors (missing required fields, invalid rule types, incompatible write strategy + schema combinations) are only discovered at runtime.

**Suggestion**: Provide a `novaflow validate` CLI command that statically validates a contract before it is executed.

Key additions:
- Schema validation against the contract JSON Schema (type checks, required fields, enum values)
- Semantic validation: e.g., `type_2_change_log` write strategy requires `naturalKey` and `changeKey` to be defined; `scd4` requires them too
- Cross-field consistency: privacy rules reference only columns that exist in the schema
- Quality rule validation: referenced columns exist, rule types are known, severity values are valid
- Output: human-readable error/warning report with line numbers pointing to the YAML file
- CI-friendly exit codes: `0` for valid, `1` for warnings, `2` for errors

This shifts contract errors left and saves engineers debugging failed pipeline runs.

---

## 8. Dependency-Aware Pipeline Orchestration

**Problem**: There is no built-in way to express that Pipeline B depends on the successful completion of Pipeline A, or to run a set of pipelines as a DAG.

**Suggestion**: Add a lightweight orchestration layer on top of the existing single-pipeline executor.

Key additions:
- A `PipelineGraph` definition (YAML or Python) that lists pipelines and their dependencies
- A graph executor that respects topological ordering and runs independent pipelines in parallel
- On failure: stop downstream pipelines, report the failure with full context
- Integration with Databricks Workflows as the scheduling backend (the graph maps to a Workflow job definition)
- `novaflow run-graph --graph pipeline_graph.yaml` CLI entry point

This does not replace Databricks Workflows — it generates and submits Workflow definitions from a higher-level declarative graph.

---

## 9. Cost & Compute Recommendations

**Problem**: Engineers have no guidance on appropriate cluster sizes or optimization opportunities for their pipelines. Over-provisioning is common.

**Suggestion**: Add a lightweight cost instrumentation layer that records compute usage per pipeline run and surfaces optimization recommendations.

Key additions:
- Record Databricks cluster DBU consumption, shuffle bytes, spill metrics, and stage duration per pipeline run into `nova_framework.compute_stats`
- Post-run advisor that flags common inefficiencies: excessive shuffle (suggests repartitioning), large spill (suggests increasing executor memory), slow stages (suggests caching or broadcast hints)
- Recommendations written to the observability tables alongside existing metrics
- Over time, trend analysis to identify which pipelines have the highest cost-per-row ratio

---

## 10. Data Sharing via Delta Sharing

**Problem**: Sharing curated data with external partners or other business units currently requires custom export jobs. There is no standardized, governed sharing mechanism.

**Suggestion**: Add a `SharingStage` and a `sharing` block to the data contract that configures Delta Sharing recipients and the share/schema/table to publish to.

Key additions:
- Contract-level `sharing` block specifying recipient names and the Unity Catalog share to publish the table to
- `SharingStage` that creates/updates the share, adds the table, and grants access to the specified recipients
- Support for row/column filters on the shared view (aligning with the existing privacy model)
- Sharing audit log written to `nova_framework.sharing_audit`

This brings governed data sharing into the same declarative model as the rest of the framework.

---

## 11. Reusable Transformation Templates

**Problem**: Common transformation patterns (RFM scoring, sessionization, slowly-changing dimensions) are re-implemented independently by each team.

**Suggestion**: Ship a curated library of parameterized transformation templates that teams can reference from their contracts without writing custom code.

Key additions:
- `nova_framework.transformations.templates` package containing ready-made transformations: RFM scoring, time-series aggregations, pivot/unpivot, sessionization, deduplication with fuzzy matching
- Templates are parameterized through `transformationConfig` in the contract, so no code changes are needed to use them
- Template registry with versioning so teams can pin to a specific template version
- Documentation for each template covering parameters, expected input schema, and example contract snippets

---

## 12. Role-Based Transformation Logic

**Problem**: Privacy masking operates at the read layer, but sometimes the transformation logic itself should differ by role — for example, analysts should see aggregated results while data scientists see row-level data.

**Suggestion**: Allow transformations to declare role-based execution variants.

Key additions:
- Contract `transformationVariants` block mapping UC roles to different transformation modules or SQL queries
- At runtime, the framework resolves the current user's roles and selects the appropriate variant
- Falls back to the default transformation if no role-specific variant matches
- Audit log records which variant was executed and for which principal

---

*Document created: 2026-03-11*
