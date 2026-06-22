# Nova Framework — High-Level Design

> **Status:** Design overview inferred from the `nova_framework` source tree.
> The codebase contains known gaps and bugs (noted in §10); this document
> describes the *intended* architecture and the patterns the framework
> implements, not the current line-by-line behaviour.

---

## 1. Purpose & Context

Nova Framework (a.k.a. *PelagisFlow*) is a **metadata-driven data pipeline
framework** for Databricks (Spark + Delta Lake + Unity Catalog). Its central
idea is **contract-driven development**: each dataset is described by a
declarative **Data Contract** (YAML, aligned to the ODCS v3.0.2 standard),
and the framework reads that contract to decide *what* to build and *how* to
build it. Pipeline authors describe the desired data product; the framework
supplies the reusable machinery (read, transform, hash, dedupe, quality,
write, govern).

The framework is organised around a medallion architecture:

| Layer | Schema prefix | Pipeline type | Typical writer |
|-------|---------------|---------------|----------------|
| Bronze | `bronze_*` | `ingestion` | `append` / `type_2_change_log` |
| Silver / Gold | `silver_*`, `gold_*` | `transformation` | `scd2`, `scd4`, `overwrite` |
| (any) | (any) | `validation` | none (DQ audit only) |

---

## 2. Execution Model at a Glance

```
Databricks Workflow task
        │  --process_queue_id --data_contract_name --source_ref --env
        ▼
workflow_entrypoint.main()            ← CLI arg parsing, single contract run
        ▼
Pipeline.run(...)                     ← orchestrator: telemetry + error handling
        ▼
ExecutionContext(...)                 ← loads DataContract, resolves env/paths
        ▼
PipelineFactory.create(context, stats)← selects pipeline by contract.pipeline_type
        ▼
BasePipeline.execute()                ← Template Method: build_stages() then run each
        ▼
Stage.run(df) → Stage.run(df) → ...   ← DataFrame threaded stage-to-stage
        ▼
WriteStage → IOFactory writer         ← Delta merge / overwrite / append / export
```

### The entry point is the unit of parallelism

`workflow_entrypoint.main()` executes **exactly one data contract** per
invocation, identified by `--data_contract_name` and tracked by
`--process_queue_id`. An overall **batch load** is achieved by invoking the
entry point **many times — including in parallel** — each call parameterised
with a different contract:

```
                ┌─ main(contract=customer, pq_id=101) ─┐
Batch driver ───┼─ main(contract=orders,   pq_id=102) ─┼─► independent runs
(workflow fan-out)─ main(contract=product,  pq_id=103) ─┘
```

Each run is **self-contained and stateless** with respect to the others:

- `process_queue_id` is the correlation key threaded through every log,
  telemetry event, stat record and DQ-error row, so concurrent runs never
  collide in the observability tables.
- `ExecutionContext` is created fresh per run and carries its own contract,
  resolved catalog/paths and a private `state` dict.
- The governance/quality engines are written as **stateless orchestrators**
  (intent vs. actual diffing, idempotent GRANT/REVOKE and `CREATE OR REPLACE`
  masking), so the same pipeline can be safely re-run and run alongside others.

This means scaling a batch is an *orchestration* concern (how many workflow
tasks the scheduler fans out), not a framework concern — the framework only
needs each invocation to be independent, which it is by design.

---

## 3. Component Architecture

```
nova_framework/
├── pipeline/            ← orchestration: entry point, factory, pipelines, stages
│   ├── workflow_entrypoint.py   CLI entry → Pipeline.run()
│   ├── orchestrator.py          Pipeline: top-level coordinator
│   ├── factory.py               PipelineFactory (registry of pipeline types)
│   ├── base.py                  BasePipeline (Template Method)
│   ├── strategies/              IngestionPipeline / TransformationPipeline / ValidationPipeline
│   ├── stages/                  AbstractStage + concrete stages
│   └── processors/              reusable DataFrame utilities (lineage/hashing/dedup)
├── core/                ← ExecutionContext, FrameworkConfig, shared models
├── contract/            ← DataContract (YAML loader/accessor)
├── io/                  ← IOFactory + readers (file/table/stream) + writers (SCD/append/...)
├── transformation/      ← pluggable SQL/Python/Scala transformation strategies + registry
├── transformations/     ← actual transformation implementations + registry YAMLs
├── quality/             ← DQEngine (cleansing + weighted validation + scoring)
├── access/              ← Unity Catalog access control + column privacy/masking
└── observability/       ← logging, stats, telemetry, metrics (persisted to Delta)
```

### 3.1 Orchestration layer (`pipeline/`)

- **`Pipeline` (orchestrator.py)** — the public API external systems call.
  Builds the `ExecutionContext` and `PipelineStats`, delegates pipeline
  selection to the factory, runs it, finalises stats, and wraps the whole run
  in telemetry + structured error handling. Returns `"SUCCESS"` / `"FAILED"`.

- **`PipelineFactory` (factory.py)** — a **registry-based Factory**. It maps
  `context.contract.pipeline_type` → a concrete `BasePipeline` subclass
  (`ingestion` / `transformation` / `validation`) and supports
  `register_pipeline()` for custom types. Unknown types raise `ValueError`.

- **`BasePipeline` (base.py)** — **Template Method** pattern. `execute()` is
  the fixed skeleton (build stages → iterate → honour `skip_condition()` →
  thread the DataFrame forward → handle errors); subclasses only implement
  `build_stages()` to declare *which* stages run and *in what order*.

### 3.2 Pipeline strategies (`pipeline/strategies/`)

Each strategy is just an ordered list of stages:

| Pipeline | Stage sequence | Purpose |
|----------|----------------|---------|
| **IngestionPipeline** | Read(file) → Lineage → Hashing → Deduplication → Quality → Write | Land raw source files into bronze with change-tracking metadata and DQ scoring. |
| **TransformationPipeline** | Transformation → Lineage → Hashing → Deduplication → Quality → Write | Build silver/gold tables from existing tables via SQL/Python/Scala logic. |
| **ValidationPipeline** | Read(table) → Quality | Audit-only: score an existing table and write violations to the DQ-errors table; no write-back to the main table. |

### 3.3 Stages & processors

- **`AbstractStage` (stages/base.py)** is the unit of work. Contract:
  - `execute(df: Optional[DataFrame]) -> DataFrame` — the stage logic
    (abstract; first stage receives `None`).
  - `run(df)` — a **decorator-style wrapper** around `execute()` that adds
    logging, timing, stats recording and error handling. Pipelines call `run`.
  - `skip_condition() -> bool` — lets a stage opt out (e.g. HashingStage skips
    when the contract defines no natural keys).
  - Data flows by **returning the transformed DataFrame**, which becomes the
    next stage's input — a chain-of-responsibility over a single DataFrame.

- **Processors** (`processors/`) are stateless helpers that hold the actual
  column logic (`LineageProcessor`, `HashingProcessor`,
  `DeduplicationProcessor`). Stages orchestrate; processors compute. This keeps
  stage classes thin and the column logic independently testable/reusable.

| Stage | Responsibility |
|-------|----------------|
| ReadStage | Read source via an IOFactory reader (`file` for ingestion, `table` for validation); record read stats. |
| TransformationStage | Resolve and execute the contract's SQL/Python/Scala transformation. |
| LineageStage | Stamp standard lineage columns (`source_file_path/name`, `process_queue_id`, `processed_at/by`). |
| HashingStage | Add `natural_key_hash`, `change_key_hash`, `partition_key` for CDC/SCD and distribution. |
| DeduplicationStage | Drop duplicate rows on the key/hash columns. |
| QualityStage | Apply cleansing rules, evaluate weighted validation rules, add `dq_score`, write violations. |
| WriteStage | Persist via an IOFactory writer chosen from the contract's `writeStrategy`. |
| PrivacyStage / AccessControlStage | (Governance) apply UC column masking / table grants by diffing intended vs. actual. |

---

## 4. The Data Contract (`contract/`)

The Data Contract is the framework's **single source of truth**. A
`DataContract(name, env)` loads a YAML file from a Unity Catalog Volume
(`/Volumes/cluk_{env}_nova/nova_framework/data_contracts/{name}.yaml`) and
exposes its content via Python properties, plus **derived** attributes:

- **Identity & schema** — `apiVersion`, `name`, `version`, `domain`,
  `dataProduct`, `schema.name` (`schema_name`/`table_name`), column
  `properties` → mapped to a Spark `StructType` via `TYPE_MAP`.
- **Derived behaviour**
  - `pipeline_type` — inferred from the schema prefix (`bronze_*` → ingestion,
    `silver_*`/`gold_*` → transformation) or set explicitly.
  - `natural_key_columns` — columns flagged `isPrimaryKey`.
  - `change_tracking_columns` — columns flagged `isChangeTracking`.
  - `recommended_partitions` — from a `volume` tier (XXS→XXXL) via
    `VOLUME_PARTITION_MAP`.
- **`customProperties`** — operational knobs: `pipelineType`, `writeStrategy`
  (`overwrite`/`append`/`type_2_change_log`/`scd2`/`scd4`/`file_export`),
  `softDelete`, and the transformation definition (`transformationSql`, or a
  registry `transformationName`/`transformationType`).
- **`quality`** — declarative `cleansing` rules and weighted `validation`
  rules (severity → weight via `SEVERITY_WEIGHTS`).
- **Governance** — access-control roles and column privacy classifications
  consumed by the `access/` subsystem.

Because all variability lives in the contract, the same pipeline code serves
any number of datasets — adding a dataset means adding a YAML file, not code.

---

## 5. Configuration & Environment (`core/`)

- **`FrameworkConfig` (config.py)** — a singleton (`get_config()`) aggregating
  `CatalogConfig` (Unity Catalog naming → `{org}_{env}_{framework}`),
  `StorageConfig` (Volume/quarantine path templates), and
  `ObservabilityConfig` (log/metrics/telemetry/stats/dq-error table names),
  plus feature flags (soft delete, schema evolution, data quality). The active
  `env` defaults from the `ENV` variable.
- **`ExecutionContext` (context.py)** — per-run runtime container. Loads the
  contract in `__post_init__`, and derives `catalog`, `data_file_path` and
  `target_table` from config + contract. Carries a `state` dict for
  cross-stage hand-off. Aliased as `PipelineContext`.
- **`core/models.py`** — shared `ExecutionStatus` enum and `ExecutionResult`
  dataclass (status, timings, metrics, `success`).

---

## 6. IO Layer (`io/`)

A two-sided **Factory + Strategy** design isolates all Spark/Delta IO.

- **Readers** (`create_reader`): `file` (`FileReader` — multi-format read,
  schema-change detection, corrupt-record isolation, invalid-row quarantine to
  Delta) and `table` (`TableReader` — read an existing Delta table). A
  `stream` reader exists as a stub.
- **Writers** (`create_writer` / `create_writer_from_contract`): the contract's
  `writeStrategy` selects one of:

| Strategy | Behaviour |
|----------|-----------|
| `overwrite` | Full refresh (reference/dimension reloads). |
| `append` | Append-only (facts, event logs). |
| `type_2_change_log` (T2CL) | SCD-2-style history via Delta MERGE on `natural_key_hash`; closes changed rows (`is_current`, `effective_from/to`), supports soft-delete tombstones, and maintains a `mv_*_curr` current-view. |
| `scd2` | T2CL plus a Delta `IDENTITY` surrogate key for star schemas. |
| `scd4` | Two-table variant: full history + a fast current-only table. |
| `file_export` | Extract delivery to parquet/csv/json/delta files. |

The merge writers implement **Change Data Capture** by comparing
`change_key_hash` against the current active version of each natural key —
which is exactly why the HashingStage runs before the WriteStage.

---

## 7. Transformation Subsystem (`transformation/` + `transformations/`)

A pluggable, polyglot transformation engine (Strategy + Registry):

- **`AbstractTransformationStrategy`** defines `transform(input_df, **kwargs)`
  and a `transformation_type`. Concrete strategies:
  - **SQL** — registers the input as a temp view and runs Spark SQL.
  - **Python** — dynamically imports a module from `transformations/python/`
    and calls its `transform(spark, input_df, **kwargs)` (function or class).
  - **Scala** — invokes precompiled JVM code over the Py4J bridge.
- **`TransformationRegistry`** loads transformation metadata from
  `transformations/registry/*.yaml` (name, type, version, module/class/jar,
  config schema, tags).
- **`TransformationLoader`** resolves a strategy from the registry by name,
  from inline SQL, by direct module/class/jar, or **from the data contract's
  `customProperties`** — the path used by `TransformationStage`.

This lets a transformation be authored in the most appropriate language while
the pipeline treats it uniformly.

---

## 8. Data Quality (`quality/dq.py`)

`DQEngine` provides two declarative rule families driven by the contract:

- **Cleansing** (mutating): trim, upper/lower, regex-replace, nullify-empty,
  normalise-boolean — applied by the QualityStage before validation.
- **Validation** (non-mutating, weighted): not-null/blank, regex,
  allowed-values, length/number/date/range, uniqueness, conditional SQL.

Validation is **non-blocking and scored** rather than fail-fast: every row
gets `dq_score` (weighted pass ratio) plus `_dq_failures`, `_dq_fail_weight`,
`_dq_error`, and failures are exploded into a violations DataFrame (with
`process_queue_id` lineage) written to the DQ-errors table. This makes quality
an *observable, gradable* property of the data rather than a gate that kills
the batch.

---

## 9. Governance & Observability

### 9.1 Access control & privacy (`access/`)
Targets Unity Catalog and uses a consistent **intent-vs-actual differential**
pattern that is idempotent and safe under parallel/repeated runs:

- **Access control** — load *intended* table privileges from YAML role
  registries (`metadata_loader`), read *actual* grants from UC
  (`uc_inspector` via `SHOW GRANTS`), compute a `PrivilegeDelta`
  (`delta_generator`), and apply GRANT/REVOKE statements (`grant_revoker`).
- **Privacy/masking** — classify columns (PII, financial, location, …),
  derive role-aware `MaskingIntent`s, read current UC masks, and reconcile via
  `CREATE OR REPLACE FUNCTION` + `ALTER TABLE … SET MASK`, using
  `is_account_group_member()` for role-based exemptions.

Both surface as pipeline stages (PrivacyStage / AccessControlStage) and as
standalone engines, and both return rich result objects (counts, success
rates, errors).

### 9.2 Observability (`observability/`)
Four cooperating concerns, all persisted to Delta tables and correlated by
`process_queue_id`:

- **`get_logger` / FrameworkLogger** — structured logging, optionally mirrored
  to a Delta log table.
- **`PipelineStats`** — primary run metrics (rows read/written/invalid, custom
  stats, throughput); `finalize()` persists the run summary.
- **`TelemetryEmitter`** — lightweight start/end/error lifecycle events.
- **`MetricsCollector`** — simple key/value metrics (legacy).

Writes are **non-blocking**: observability failures are logged but never fail
the pipeline.

---

## 10. Design Patterns Summary

| Pattern | Where | Why |
|---------|-------|-----|
| Template Method | `BasePipeline.execute()` | Fixed run skeleton, pluggable `build_stages()`. |
| Strategy | Pipeline strategies, IO writers/readers, transformation languages, write strategies | Swappable behaviour selected from the contract. |
| Factory (registry) | `PipelineFactory`, `IOFactory`, `TransformationRegistry/Loader` | Decouple creation from use; allow registration of new types. |
| Chain of Responsibility | Stage sequence threading one DataFrame | Linear, composable processing. |
| Decorator | `AbstractStage.run()` wrapping `execute()` | Cross-cutting logging/timing/stats/errors. |
| Singleton | `FrameworkConfig` via `get_config()` | One environment-aware config. |
| Differential reconciliation | `access/` intent-vs-actual | Idempotent, re-runnable governance. |
| Metadata-driven config | Data Contracts + YAML registries | Add datasets/transformations without code. |

---

## 11. Known Gaps & Bugs (as observed)

These do not change the intended design but should be fixed for the framework
to run end-to-end:

1. **`workflow_entrypoint.py` is duplicated** — the module body (docstring,
   imports, `main()`, `__main__` guard) appears twice; the first `main()` is
   also truncated mid-`try`. The file needs de-duplicating to a single copy.
2. **Inconsistent import roots** — some modules use package-absolute imports
   (`from nova_framework.pipeline…`) while others use top-level imports
   (`from pipeline…`, `from core…`). The two cannot both succeed under one
   `sys.path`; the entry point compensates with `sys.path` hacks. Standardise
   on `nova_framework.*`.
3. **`table_reader.py`** references `logger` without importing it.
4. **`FileReader` quarantine** uses `context.quarantine_path`, but
   `ExecutionContext` exposes no such property (only `StorageConfig` has the
   template). The quarantine path needs wiring through the context.
5. **Privacy/Access stages are not wired into the built-in pipelines** —
   `build_stages()` for ingestion/transformation does not add them, and
   `PrivacyStage` lacks a `skip_condition()`. Governance is currently
   reachable only via the standalone engines.
6. **`stream_reader.py` / `privilege_calculator.py`** appear to be empty or
   stub implementations.
7. **Duplicate `_expand_columns()`** definition in `contract.py` (the second
   shadows the first).
8. **Implicit contract-shape assumptions** — stages assume contract attributes
   (`natural_key_columns`, `cleansing_rules`, etc.) and lineage columns exist;
   there is no upfront contract validation, so missing fields surface as
   runtime `AttributeError`s.

---

## 12. End-to-End Example (Ingestion)

```
main(--data_contract_name customer_data --source_ref 2024-11-28 --env dev --process_queue_id 101)
  → Pipeline.run()
     → ExecutionContext loads customer_data.yaml
        • pipeline_type = ingestion, writeStrategy = type_2_change_log
        • target = cluk_dev_nova.bronze_sales.customer
     → PipelineFactory → IngestionPipeline
        → ReadStage(file)      reads the dated source file, quarantines bad rows
        → LineageStage         stamps source/run lineage columns
        → HashingStage         adds natural_key_hash, change_key_hash, partition_key
        → DeduplicationStage   drops dupes on the hashes
        → QualityStage         cleanses, scores dq_score, writes violations
        → WriteStage           T2CL MERGE: close changed rows, insert new/changed,
                               refresh mv_customer_curr
     → PipelineStats.finalize() persists rows read/written/invalid + throughput
  → "SUCCESS"
```

Running the same entry point concurrently for `orders` (pq_id 102) and
`product` (pq_id 103) performs the overall batch load in parallel, with each
run isolated by its own context and correlated in the observability tables by
its `process_queue_id`.
