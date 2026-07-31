# Architecture & design rationale

This document explains *why* the lakehouse is shaped the way it is. The README is the
overview; this is the decision record.

## End-to-end data flow

```mermaid
flowchart TB
    subgraph SRC["Sources"]
        S1["EHR encounter export"]
        S2["Dialysis machine telemetry<br/>files landing on a UC Volume"]
        S3["Patient registry<br/>full daily extract"]
    end

    subgraph BRZ["BRONZE - raw + lineage"]
        B1["bronze_encounters"]
        B2["bronze_machine_events"]
        B3["bronze_patients"]
    end

    subgraph SLV["SILVER - clean, de-duplicated, conformed"]
        V1["silver_encounters_readmit<br/>typed, deduped, 30-day flag"]
        V2["silver_machine_events<br/>streaming MERGE via foreachBatch"]
        V3["silver_patients"]
        V4["dim_patient - SCD Type 2<br/>two-step MERGE<br/>valid_from / valid_to / is_current"]
    end

    subgraph GLD["GOLD - business metrics"]
        G1["gold_department_daily<br/>30-day readmission rate"]
        G2["gold_alarm_by_department"]
        G3["gold_machine_status"]
    end

    subgraph PLT["PLATINUM - one row, one decision"]
        P1["platinum_department_risk<br/>severity + recommended action"]
    end

    S1 -->|batch ingest| B1
    S2 -->|Auto Loader cloudFiles<br/>schema evolution + checkpoint| B2
    S3 -->|batch ingest| B3
    B1 --> V1
    B2 --> V2
    B3 --> V3
    V3 -->|derive what changed| V4
    V1 --> G1
    V2 --> G2
    V2 --> G3
    V4 -.->|current version only| G2
    G1 --> P1
    G2 --> P1
```

> **Scope note.** `dim_patient`, `gold_alarm_by_department` and `platinum_department_risk`
> (sections E-H of notebook `03`) are described here but are **not yet created by any
> notebook committed to this repo** — the committed copy of `03` stops at section D. This
> document deliberately describes the design ahead of the commit rather than the other way
> round; see the status note in the README. Everything else in the diagram is created by
> the notebooks as committed.

Two things are worth reading off this diagram.

**`dim_patient` is fed by a full daily extract, not a change feed.** The registry does
not emit CDC, so "what changed since yesterday" is not given to the pipeline — it has to
be *derived* by comparing today's extract against what is on file. That derivation is
the entire risk surface of an SCD2 built this way: the volume of rows you receive each
day is not the volume of rows that actually changed, and the code is what decides which
is which.

**The dashed edge is a join on `is_current = true`, not an as-of join.** The alarm panel
answers "which department owns this machine's patients *right now*" — correct for an
operational panel, and the wrong question for a historical KPI, where each event should
be matched to the department that was active *at event time*. The as-of temporal join is
the natural next step once the SCD2 dimension exists; it is deliberately not built here,
and this is the trade-off being declared rather than hidden.

## Medallion layers as contracts

Each layer has a **contract** — a promise about what the data means at that point. A
downstream consumer should never have to re-do an upstream layer's job.

| Layer | Contract (what a consumer can rely on) |
|---|---|
| **Bronze** | Exactly what arrived, plus lineage (`ingest_ts`, `source_file`). Nothing dropped, nothing fixed. Replayable source of truth. |
| **Silver** | Typed, filtered, **de-duplicated** by business key, conformed across sources, joined, **upserted**. One row per real-world entity. |
| **Gold** | Aggregated, business-named metrics ready for consumption. No cleaning logic lives here. |

Keeping cleaning out of Gold is deliberate: if the metric is wrong, you know the bug
is in Silver, not in the aggregation.

## Why de-duplication is in Silver (and is non-negotiable)

The raw export contains duplicate `encounter_id`s. Because the headline metric is a
**rate** built on `COUNT(*)`, duplicates inflate both the numerator and denominator
and silently distort the answer. De-duplication is therefore **semantic**: removing
it changes the result, so it belongs in the layer that promises "one row per entity".

## Idempotency as the definition of "done"

A pipeline is only trustworthy if re-running it doesn't change the result. Every
incremental write uses Delta `MERGE` keyed on a business key, and the acceptance test
for each session is: **run twice, counts unchanged**. Streaming adds checkpoints so a
crash-and-restart reprocesses nothing (exactly-once).

## Incremental & streaming ingestion (Session 3)

- **Auto Loader (`cloudFiles`)** discovers only new files via a tracked schema +
  checkpoint, instead of re-scanning the whole landing directory.
- **`foreachBatch` + MERGE** turns an append-only stream into an **upsert** stream:
  each micro-batch is a normal batch DataFrame inside which a Delta MERGE runs.
- **SCD Type 2** on the patient master closes the old row (`valid_to`,
  `is_current=false`) and opens a new one (`valid_from`, `is_current=true`) so the
  question *"which service did this patient belong to **when** they were admitted?"*
  stays answerable.

## Table layout: Liquid Clustering by default

New tables use **Liquid Clustering** (`CLUSTER BY` + `OPTIMIZE`), not Z-ORDER.
Z-ORDER is reserved for legacy tables not yet migrated. Hive-style partitioning is
used **only** for physical separation needs (e.g. GDPR retention/erasure by block),
never as a default performance lever on small tables.

## Platinum: a fourth, declared layer beyond Gold

Bronze/Silver/Gold is the full Medallion architecture Databricks documents. What we
call **Platinum** here is not part of that vocabulary — it is a layer some
practitioners have started building on top of Gold for **consumption-specific,
decision-ready output**, and we adopt the name for exactly that reason while saying,
explicitly, that it is our extension, not a platform feature.

**Why it earns its own layer instead of being "just another Gold table":** Gold answers
*what happened* (a rate, a count). `platinum_department_risk` answers *what to do about
it* — it crosses two Gold facts that live in separate tables (readmission rate, alarm
rate), both already aggregated to the department grain, and adds a threshold, a
severity, and a recommended action. That is a different contract from Gold's ("business
aggregate") — Platinum's contract is: **one row, one decision, defensible in one
sentence.**

**Grain discipline:** the join only combines Gold facts that already share a grain
(department). `gold_readmission_by_region` (region grain) and `gold_machine_status`
(machine grain) were deliberately left out — joining across mismatched grains to add
columns would blur the exact number the layer exists to make trustworthy.

**Thresholds are configuration, not logic.** `READMISSION_THRESHOLD` (illustrative CMS
HRRP baseline, ~20% national rate at program inception, 2012) and `ALARM_Z_THRESHOLD`
(a statistical control limit against this fleet's own mean — no public benchmark exists
for "% of dialysis readings that are alarms") are both named constants at the top of the
cell, not buried in the branching logic. A real deployment would move them to a small
per-client config table; not built here because a config table for a one-client demo is
complexity without payoff — noted as a next step.

**What this layer is not:** a statistical or ML risk model. It is a transparent
2-signal rule (HIGH/MEDIUM/LOW by crossing two boolean flags). That is a deliberate,
defensible choice for a v1 — the honest answer to "why not something smarter" is that a
smarter model needs to be backtested against realised outcomes first, and this project
has one snapshot of synthetic data, not a labeled history to validate against.

## Reading cost without a bill (Free Edition)

Free Edition has no invoice, so cost is read from the **Query Profile** using four
signals, not the task count:

1. **Spill to disk** — a partition didn't fit in memory (the #1 "costs too much" sign).
2. **Skew** — a stage's max task duration ≫ its median (a straggler / hot key).
3. **Shuffle bytes** — the expensive part; filter and project *before* the shuffle.
4. **Data read vs needed** — is file skipping / pruning happening, or a full scan?

Rule: don't optimize the number of tasks; aim for **no spill, no skew, small
shuffle, time proportional to data**. If that holds, stop.
