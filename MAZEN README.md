# Find the Golden Crosses: Databricks Spark Homework 1

## Project overview

This project implements a three-stage Delta Lake pipeline for daily AAPL, MSFT, and NVDA stock bars:

1. **Bronze:** Read historical OHLCV CSV files, filter dates, attach a unique `batch_id`, and append snapshots to Delta.
2. **Silver:** Collapse exact duplicates, validate bars in priority order, quarantine rejected rows, report zero-volume warnings, and merge accepted bars by business key.
3. **Gold:** Publish monthly stock summaries and 50-session/200-session SMA crossover events.

`00_driver` is the single entry point. It executes Bronze, then Silver with the Bronze `batch_id`, then Gold. A failure prevents downstream notebook calls.

> **Important source limitation:** The original assignment requires Bronze to download live Yahoo Finance bars. The attempted `yfinance` download failed because Databricks Serverless could not resolve Yahoo Finance hostnames. The successful demonstration uses separately downloaded **Pubmarks** OHLCV CSV files in a Unity Catalog volume. The data is labeled `source=pubmarks`; it has **not** been verified as originating from Yahoo Finance. This is a documented deviation from the assignment requirement, not an equivalent Yahoo ingestion implementation.

## Contents

| File | Purpose |
|---|---|
| `00_driver.py` | Runnable pipeline entry point |
| `01_bronze.py` | Actual CSV-based Bronze ingestion (export the updated Databricks notebook) |
| `02_silver.py` | Validation, quarantine and Delta merge |
| `03_gold.py` | Monthly summaries and crossover events |
| `common.py` | Shared schemas, validation and Gold transformations |
| `verification.py` | Published-table checks, replay and isolated synthetic Spark tests |
| `evidence.md` | Recorded run settings, results, reconciliation, test evidence and limitations |
| `lake-flow.md` | Renderable Mermaid flow diagram and example traces |
| `AAPL.csv`, `MSFT.csv`, `NVDA.csv` | Input data files, if redistribution is permitted; otherwise obtain them from the attributed public dataset |

## Requirements

- Databricks workspace with Spark/Delta and Unity Catalog.
- Permission to use Serverless compute, create tables in `workspace.default`, and read a Unity Catalog volume.
- A Python workspace file `common.py` available alongside the notebooks.
- Three daily OHLCV CSV files with headers `date`, `open`, `high`, `low`, `close`, `volume` (case-insensitive), each containing at least 201 rows in the selected date range.
- The CSV fallback does **not** require `yfinance` to be installed or outbound access to Yahoo Finance.

## Workspace layout and setup

The successful run used the following personal workspace folder:

```text
/Workspace/Users/mazen_mroueh@outlook.com/golden_cross/
    00_driver            (Databricks notebook)
    01_bronze            (Databricks notebook)
    02_silver            (Databricks notebook)
    03_gold              (Databricks notebook)
    verification         (Databricks notebook)
    common.py            (regular Python workspace file)
```

1. Import the `.py` notebook source files into that folder as Databricks notebooks. Upload `common.py` as a **regular Python file**, not a notebook.
2. If using a different workspace folder, change the notebook paths in `00_driver.py` and `verification.py` and the `sys.path.insert` statements in processing notebooks.
3. Create the volume, if needed, in a separate setup cell:

   ```python
   spark.sql("CREATE VOLUME IF NOT EXISTS workspace.default.stock_data")
   ```

4. Upload `AAPL.csv`, `MSFT.csv`, and `NVDA.csv` to:

   ```text
   /Volumes/workspace/default/stock_data/
   ```

5. Confirm the three files are present:

   ```python
   display(dbutils.fs.ls('/Volumes/workspace/default/stock_data/'))
   ```

6. Ensure the shared `validate` function in `common.py` accepts `source == 'pubmarks'`, and the live Gold filter in `03_gold.py` selects `source = 'pubmarks'`. This preserves accurate attribution to the actual input dataset.

## Run parameters

| Parameter | Value used |
|---|---|
| `catalog` | `workspace` |
| `schema` | `default` |
| `prefix` | `gc_mazen_01` |
| `start` | `2023-01-01` (inclusive) |
| `end` | `2026-01-01` (exclusive) |
| Symbols | `AAPL`, `MSFT`, `NVDA` |
| Interval | `1d` |
| Source | `pubmarks` |

Use a **fresh prefix** for a new independent run. Make sure the widgets in each notebook match the driver arguments. The successful Bronze CSV workaround included a temporary hard-coded `catalog = 'workspace'` override to avoid a stale widget; remove this override if using another catalog and set the widget properly.

## Launch the pipeline

1. Attach `00_driver` to Serverless compute.
2. Set the parameters above (or another writable catalog/schema and fresh prefix).
3. Click **Run All** in `00_driver`. Do not manually run the three stages for the primary pipeline evidence.
4. The driver invokes Bronze, passes its returned `batch_id` to Silver, and then invokes Gold.
5. Record the `BRONZE_BATCH_ID`, `SILVER_RESULT` and `PIPELINE_COMPLETE` output.

The successful observed run produced:

```text
BRONZE_BATCH_ID: 7698ee77-9808-43df-a7c6-584e2f200c72
SILVER_RESULT: {'batch_id': '7698ee77-9808-43df-a7c6-584e2f200c72', 'accepted': 2256, 'rejected': 0, 'zero_volume': 0, 'reasons': {}}
PIPELINE_COMPLETE 7698ee77-9808-43df-a7c6-584e2f200c72
```

## Published Delta tables

The prefix `gc_mazen_01` produces:

```text
workspace.default.gc_mazen_01_bronze
workspace.default.gc_mazen_01_quarantine
workspace.default.gc_mazen_01_silver
workspace.default.gc_mazen_01_gold_monthly
workspace.default.gc_mazen_01_gold_crossovers
```

- **Bar key:** `(source, symbol, bar_interval, bar_date)`.
- **Validation priority:** baseline row checks → weekend (`weekend_session`) → fractional volume (`fractional_volume`) → conflicts (`conflicting_bar`). Exactly one rejection reason is assigned per rejected row.
- **Zero volume:** accepted and counted as a session; warning counted after conflict handling.
- **Gold monthly:** `observed_sessions`, `total_volume`, `average_close` grouped by source, ticker, interval and month.
- **Crossovers:** 50- and 200-observed-session simple moving averages of accepted closes. Signal requires both current and previous full averages; the first possible signal is on session 201.

## Verify and replay

1. Open `verification` on Serverless.
2. Set the same `catalog`, `schema`, `prefix` and the saved `batch_id`.
3. Confirm notebook replay paths point to the personal workspace folder above.
4. Ensure the verification script reruns **both** stages after snapshotting the published tables:

   ```python
   dbutils.notebook.run(
       '/Users/mazen_mroueh@outlook.com/golden_cross/02_silver', 0, args
   )
   dbutils.notebook.run(
       '/Users/mazen_mroueh@outlook.com/golden_cross/03_gold', 0, args
   )
   ```

5. Run verification. It checks published Bronze/Silver counts, quarantine, warnings, monthly reconciliation, crossover events, replay equality, no duplicate Silver keys, and isolated synthetic checks for validation precedence and both signal types.
6. Save the actual notebook outputs or screenshots in the submission, and update `evidence.md` if a new replay run adds results.

Observed published results: **752 accepted daily sessions per ticker**, **2,256 total**, **0 quarantined**, **0 zero-volume warnings**, and **12 crossover events**. The verification notebook reported monthly metrics matched and passed its inline validation and crossover tests. The initial observed verification replay confirmed unchanged Gold tables after Silver replay, but did not show a separate Gold rerun; perform step 4 to fully demonstrate the assignment's requested replay sequence.

## Submission checklist

- [ ] Export the final modified Databricks notebooks as **Source (.py)**, not the original pre-edit files.
- [ ] Include `common.py` and any other local dependencies.
- [ ] Include the driver notebook (`00_driver.py`) and setup instructions (this README).
- [ ] Include `evidence.md` with actual run outputs and replay results.
- [ ] Include `lake-flow.md` with renderable Mermaid.
- [ ] Include screenshots referenced by the evidence, if any.
- [ ] Document the Pubmarks CSV fallback and the original Yahoo Finance network failure honestly.
- [ ] Zip the final folder and upload the ZIP to the assignment page.

## Attribution

The fallback OHLCV CSV files were sourced from the public Pubmarks dataset: https://github.com/Pubmarks/datasets . Data licensing and upstream provenance should be checked before redistributing the CSV files. Synthetic inline Spark rows are clearly identified as test fixtures and were not written to the live published tables.
