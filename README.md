# Clinical Lakehouse on Databricks — From Raw EHR to an Actionable Metric

> A miniature, end-to-end **Medallion lakehouse** (Bronze → Silver → Gold) built on
> **Databricks + Delta Lake** that turns a messy clinical export into one decision:
> **which hospital services have the highest 30-day readmission rate?**

![Databricks](https://img.shields.io/badge/Databricks-Free%20Edition-FF3621?logo=databricks&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-ACID-00ADD8)
![PySpark](https://img.shields.io/badge/PySpark-Structured%20Streaming-E25A1C?logo=apachespark&logoColor=white)
![Architecture](https://img.shields.io/badge/Architecture-Medallion-FBBF24)
[![CI](https://github.com/alejandrocaldentey/clinical-lakehouse-databricks/actions/workflows/ci.yml/badge.svg)](https://github.com/alejandrocaldentey/clinical-lakehouse-databricks/actions/workflows/ci.yml)

---

> **Status: ✅ complete, checked on open-source Spark.** CI runs the three notebooks from start to finish
> on Spark + Delta Lake and checks what they promise. Two things are specific to Databricks and are *not*
> covered by that run: Auto Loader (replaced by Spark's file stream) and the serverless environment.
> Sections E-H of notebook `03` have not been run on Databricks yet.

---

## Why this project

A 30-day readmission rate is a proxy for both **care quality** and **cost** (it is
often penalized by payers). This repo answers that question the *right* way for a
data platform: not with a one-off query, but with a **reproducible, layered pipeline**
that ingests raw data, cleans and de-duplicates it, models it, and serves a metric —
with auditability and idempotency built in, not bolted on.

It is intentionally small in data volume but **production-shaped** in its engineering:
the same code runs on a real cloud object store by changing a path.

---

## What the run proves

| Check | Result |
|---|---|
| Same ingestion repeated: rows in Bronze | 150,000 → 150,000 |
| Two new files arrive: only those enter | 250,000 |
| Patient history after day 1 | 801 rows, 801 current |
| Day 2 sends 806 rows, 46 matter, and it is loaded twice | 847 rows, 806 current, 41 closed |
| A failing machine is planted in Neurology | Neurology, and only Neurology, turns `HIGH` |

**Running it also found a mistake.** The notebook calculated a readmission rate of 0.71 and the right one
is 0.43. The first admission of each patient has no previous one, so its flag was null and `AVG` dropped it
from the denominator. It also changed which department came first. The data was clean; the definition was
not. The check now lives in CI.

## Is it ready for an AI agent?

An agent is only as reliable as the architecture under it. Every case in
[my portfolio](https://github.com/alejandrocaldentey) is checked against the same five layers.

| Layer | Status | In this repository |
|---|---|---|
| **1. Tested data** | ✅ | CI runs every notebook and checks the results above |
| **2. Certified metrics** | 🟡 | Thresholds are named configuration, but the metric definitions still live inside the notebooks |
| **3. Tools for the agent** | ⚪ | Read-only access to Gold and Platinum, the only layers without patient identifiers |
| **4. Measured agent** | ⚪ | Questions that try to reach one patient: the agent must refuse all of them |
| **5. A person decides** | ✅ | Platinum recommends one action per department. A person takes it |

✅ works · 🟡 in part · ⚪ designed only

**Why it matters here:** this is health data. The first design question is not what the agent can answer,
but what it must never see.

## The business question

> **Which clinical services have the highest 30-day readmission rate?**

Answering it reliably requires solving the problems a junior pipeline usually gets
wrong: duplicate encounters inflating counts, null handling biasing averages,
incremental ingestion without reprocessing, and exactly-once guarantees.

---

## Architecture (Medallion)

```mermaid
flowchart LR
    A[Raw EHR export<br/>+ machine event files] -->|Auto Loader / ingest| B[(BRONZE<br/>raw + lineage<br/>ingest_ts, source_file)]
    B -->|type, filter, dedup,<br/>enrich, conform schemas| C[(SILVER<br/>clean, de-duplicated,<br/>joined, upserted)]
    C -->|aggregate by service/day| D[(GOLD<br/>business metrics:<br/>readmission rate, alarms)]
    D --> E[Visual answer /<br/>decision panel]
```

| Layer | Responsibility | Key techniques |
|---|---|---|
| **Bronze** | Raw, untouched, traceable | `ingest_ts`, `source_file`, schema-on-read |
| **Silver** | Clean, typed, de-duplicated, conformed, joined, **upserted** | `dropDuplicates`, window `lag`, multi-source joins, **streaming MERGE** |
| **Gold** | Business-ready aggregates | `GROUP BY` by service/day, readmission rate, alarm KPIs |

---

## What's inside (built across three sessions)

**1 · Medallion baseline** — `notebooks/01_medallion_base.ipynb`
Synthetic dirty EHR (2,050 rows, nulls + 50 duplicates) → Bronze → Silver
(typing, filtering, **de-duplication**, age bands) → 30-day readmission detection
with a window `lag` → Gold by service/day → idempotent incremental `MERGE` → data
quality assertions → `OPTIMIZE`, `DESCRIBE HISTORY`, **time travel**, Liquid Clustering.

**2 · Multi-source + near-real-time** — `notebooks/02_multisource.ipynb`
Three sources that must be **cross-referenced**: encounters × patient master ×
dialysis-machine events. Schema conformation, business keys across sources,
broadcast vs shuffle joins, append idempotency. Scaled with `spark.range`
(~800k+ rows) so shuffle/partitions/broadcast are **visible in the Query Profile**.

**3 · Real incremental ingestion** — `notebooks/03_streaming_autoloader_scd2.ipynb`
**Auto Loader (`cloudFiles`)** discovers new files on a Unity Catalog Volume with
schema evolution + checkpoint (**exactly-once**); **streaming MERGE** via
`foreachBatch` upserts to Silver; **SCD Type 2** `dim_patient` (two-step MERGE:
close current row, insert new version) built from the registry's **full daily
extract**; Gold joins the event stream against the *current* dimension version
and reads the merge/join cost in the Query Profile.

**4 · Prescriptive insight (Platinum layer)** — same notebook, section H.
`platinum_department_risk` crosses two Gold facts (readmission x alarms) at their
shared department grain and turns them into a **decision**, not just a number:
sourced thresholds (CMS HRRP baseline for readmission; a control limit for
proportions for alarms, since no external benchmark applies to that metric), a severity, a
recommended action, and a generated one-sentence insight per department. "Platinum"
is not an official Databricks tier — it is a deliberate, declared extension (see
`docs/ARCHITECTURE.md`).

---

## Key engineering decisions

- **Idempotency as a contract.** Every write is re-runnable: running the whole
  notebook twice leaves counts unchanged. Proven with an explicit double-run test,
  not assumed.
- **De-duplication is semantic, not cosmetic.** Dropping duplicate `encounter_id`s
  changes `COUNT(*)` and therefore the readmission rate. An AI assistant suggested
  removing it "because it doesn't show today" — rejected; it changes the answer.
- **Null handling is documented, not silently imputed.** `na.fill(0)` biases the
  mean downward (4.03 vs 4.56); default is to keep nulls and document, not to fake a value.
- **Liquid Clustering by default** on new tables (`CLUSTER BY` + `OPTIMIZE`); never
  Z-ORDER on new tables. Partitioning only for physical separation (GDPR retention).
- **Exactly-once ingestion** via Auto Loader checkpoint + offset, with a live demo:
  re-running does not reprocess; dropping new files ingests only those.
- **Cost read from the Query Profile**, not from the task count: look for spill,
  skew (max ≫ median), shuffle bytes, and file skipping.
- **Thresholds are sourced, not invented — and never borrowed from a metric they don't
  measure.** The readmission cutoff cites a real CMS baseline; the alarm cutoff uses a
  statistical control limit against the fleet's own mean because no public benchmark
  exists for that specific metric. Both are written as configuration (a real deployment
  varies them per client), not hardcoded business logic.

---

## Tech stack

`Databricks (Free Edition, serverless)` · `Delta Lake` · `PySpark` · `Spark SQL` ·
`Structured Streaming` · `Auto Loader (cloudFiles)` · `Unity Catalog (Volumes)` ·
`Medallion architecture` · `SCD Type 2` · `Prescriptive analytics (Platinum layer)`

---

## Repo structure

```
clinical-lakehouse-databricks/
├── README.md
├── .gitignore
├── .github/
│   └── workflows/
│       └── ci.yml               # runs the notebooks + secret/data scan
├── notebooks/
│   ├── 01_medallion_base.ipynb
│   ├── 02_multisource.ipynb
│   └── 03_streaming_autoloader_scd2.ipynb
├── tools/
│   └── run_local.py             # runs everything on open-source Spark
└── docs/
    ├── ARCHITECTURE.md          # design rationale, layer contracts
    └── query-profile-notes.md   # how to read cost/health of a job
```

### What CI checks

- **The notebooks run.** [`tools/run_local.py`](tools/run_local.py) executes them on open-source Spark +
  Delta Lake, in the documented order, repeating the cells that must be safe to repeat. It translates only
  what is exclusive to Databricks, and lists it.
- **Nothing leaks.** No credential, token or workspace hostname in any cell, and no data file committed:
  every dataset is generated in the notebook from a seed.

---

## How to run

1. Sign in to **Databricks Free Edition** (serverless; no cluster config needed).
2. `File → Import` each notebook from `notebooks/`.
3. Run `01` top-to-bottom first (it creates the `clinical_demo` catalog/schema and
   the base tables); `02` and `03` build on the same lakehouse.
4. Without Databricks (Java 17+ and Python): `pip install -r tools/requirements.txt && python tools/run_local.py`.
5. All data is **synthetic and generated in-notebook** (same `seed` → reproducible).
   No external data or credentials required.

---

## Honest notes

- **Data is synthetic**, so the readmission number is illustrative — the *same
  pipeline* produces the real answer on real data.
- **Free Edition** has no S3/ADLS bucket, so Auto Loader reads from a **Unity Catalog
  Volume**; the same code points to `s3://`/`abfss://` in production by changing the
  path. Streaming uses `trigger(availableNow=True)` to avoid leaving compute running.

---

## About

Built as a hands-on data-engineering case study, sized for a SME analytics context.
The clinical/dialysis framing mirrors a real reporting need (alarm and readmission
panels by service). Architecture and pipeline by **Alejandro Caldentey** ·
[Datalethia](https://datalethia.com).
