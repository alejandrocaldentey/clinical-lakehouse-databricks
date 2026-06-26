# Architecture & design rationale

This document explains *why* the lakehouse is shaped the way it is. The README is the
overview; this is the decision record.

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

## Reading cost without a bill (Free Edition)

Free Edition has no invoice, so cost is read from the **Query Profile** using four
signals, not the task count:

1. **Spill to disk** — a partition didn't fit in memory (the #1 "costs too much" sign).
2. **Skew** — a stage's max task duration ≫ its median (a straggler / hot key).
3. **Shuffle bytes** — the expensive part; filter and project *before* the shuffle.
4. **Data read vs needed** — is file skipping / pruning happening, or a full scan?

Rule: don't optimize the number of tasks; aim for **no spill, no skew, small
shuffle, time proportional to data**. If that holds, stop.
