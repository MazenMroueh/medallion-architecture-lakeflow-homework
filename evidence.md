# Find the Golden Crosses: Execution Evidence

## 1. Run configuration

| Setting | Value |
|---|---|
| Catalog | `workspace` |
| Schema | `default` |
| Prefix | `gc_mazen_01` |
| Symbols | `AAPL`, `MSFT`, `NVDA` |
| Start (inclusive) | `2023-01-01` |
| End (exclusive) | `2026-01-01` |
| Bar interval | `1d` |
| Compute | Databricks Serverless |
| Bronze batch ID | `7698ee77-9808-43df-a7c6-584e2f200c72` |
| Source field | `pubmarks` |
| Source files | `/Volumes/workspace/default/stock_data/{AAPL,MSFT,NVDA}.csv` |

**Source deviation:** The assignment specifies live Yahoo Finance ingestion. The initial Yahoo Finance download failed in Databricks Serverless with DNS resolution errors (`query1.finance.yahoo.com` / `query2.finance.yahoo.com`). The completed run used public Pubmarks OHLCV CSV files uploaded to a Unity Catalog volume instead. Their upstream provenance was not verified as Yahoo Finance. This is a workaround and does **not** demonstrate compliance with the live Yahoo ingestion requirement.

## 2. Pipeline execution

The single driver notebook `00_driver` executed Bronze, Silver and Gold in sequence, passing the Bronze-generated `batch_id` into Silver. The Databricks notebook output showed:

```text
BRONZE_BATCH_ID: 7698ee77-9808-43df-a7c6-584e2f200c72
SILVER_RESULT: {'batch_id': '7698ee77-9808-43df-a7c6-584e2f200c72', 'accepted': 2256, 'rejected': 0, 'zero_volume': 0, 'reasons': {}}
PIPELINE_COMPLETE 7698ee77-9808-43df-a7c6-584e2f200c72
```

The driver workflow showed all three notebook tasks completed on December 30, 2026. The verification run was observed on December 31, 2026.

## 3. Published Bronze and Silver checks

The selected Bronze batch contained 752 rows for each symbol. Published Silver rows were:

| Symbol | Accepted sessions | First date | Last date |
|---|---:|---|---|
| AAPL | 752 | 2023-01-03 | 2025-12-31 |
| MSFT | 752 | 2023-01-03 | 2025-12-31 |
| NVDA | 752 | 2023-01-03 | 2025-12-31 |
| **Total** | **2,256** | | |

Published Silver sample dates and volumes for AAPL:

| Date | Volume |
|---|---:|
| 2023-01-03 | 112,117,500 |
| 2023-01-04 | 89,113,600 |
| 2023-01-05 | 80,962,700 |
| 2023-01-06 | 87,754,700 |
| 2023-01-09 | 70,790,800 |

Quarantine grouped by reason for the selected batch returned **no rows**. Rejected row count: **0**. Post-conflict `zero_volume` warning count: **0**.

## 4. Published Gold monthly reconciliation

The verification notebook independently aggregated published Silver and compared `(source, symbol, bar_interval, month, observed_sessions, total_volume)` against published Gold using `exceptAll` in both directions. Output:

```text
MONTHLY RECONCILIATION
Monthly metrics match
```

Examples from the published monthly Gold table:

| Symbol | Month | Observed sessions | Total volume |
|---|---|---:|---:|
| AAPL | 2023-05-01 | 22 | 1,275,364,700 |
| MSFT | 2023-08-01 | 23 | 479,476,200 |
| NVDA | 2023-10-01 | 22 | 10,141,101,000 |

These values were included in the published reconciliation. For a screenshot focused on one ticker/month, use the AAPL May 2023 row.

## 5. Published crossover events

Published `workspace.default.gc_mazen_01_gold_crossovers` contained **12** events:

| Symbol | Date | SMA 50 | SMA 200 | Signal |
|---|---|---:|---:|---|
| AAPL | 2024-03-13 | 183.7712 | 183.87025 | death_cross |
| AAPL | 2024-06-13 | 182.4854 | 182.2824 | golden_cross |
| AAPL | 2025-04-07 | 228.1940 | 228.84185 | death_cross |
| AAPL | 2025-09-15 | 221.5888 | 221.55185 | golden_cross |
| MSFT | 2024-11-01 | 420.6874 | 420.8283 | death_cross |
| MSFT | 2024-11-13 | 421.7072 | 421.4811 | golden_cross |
| MSFT | 2024-11-25 | 421.6594 | 421.8169 | death_cross |
| MSFT | 2024-12-13 | 423.9934 | 423.76875 | golden_cross |
| MSFT | 2025-02-25 | 425.6992 | 426.2149 | death_cross |
| MSFT | 2025-06-10 | 419.9936 | 418.66275 | golden_cross |
| NVDA | 2025-03-20 | 127.3866 | 127.749615 | death_cross |
| NVDA | 2025-06-27 | 129.5612 | 129.20355 | golden_cross |

Numbers above are rounded for display; the published Delta table retains its original floating-point values.

## 6. Inline Silver checks (synthetic; separate from live tables)

The verification notebook called the same `validate` function on constructed Spark rows:

- Saturday `2025-01-04`, fractional volume `2.5`: **weekend_session** only (weekend precedence).
- Monday `2025-01-06`, fractional volume `2.5`: **fractional_volume**.
- Tuesday `2025-01-07`, zero volume `0.0`: **accepted**, warning count `1`; monthly observed sessions `1` and total volume `0`.

Observed output:

```text
INLINE SILVER PASS: weekend precedence, fractional weekday, zero-volume accepted and counted
```

## 7. Inline Gold SMA and crossover checks (synthetic; separate from live tables)

The reproducible test used 500 weekday observations: 200 closes at 100, 100 closes at 150, then 200 closes at 50. The same `crossovers` function produced exactly two events:

| Signal | Date | Previous SMA 50 | Previous SMA 200 | Current SMA 50 | Current SMA 200 |
|---|---|---:|---:|---:|---:|
| golden_cross | 2023-10-09 | 100.0 | 100.0 | 101.0 | 100.25 |
| death_cross | 2024-03-15 | 122.0 | 121.5 | 120.0 | 121.25 |

The assertions also confirmed no events during the 200-session warm-up and no repeated events while remaining on the same side. Observed output:

```text
INLINE GOLD PASS: both signals, full warmup, previous/current SMA proof, no repeated same-side signals
```

## 8. Replay and idempotence

The verification notebook reran Silver using the saved Bronze batch ID, without downloading/refetching data, and compared published Silver, batch quarantine, monthly Gold, and crossover rows before and after. It also checked for duplicate Silver business keys.

Observed output:

```text
REPLAY SILVER: {"batch_id": "7698ee77-9808-43df-a7c6-584e2f200c72", "accepted": 2256, "rejected": 0, "zero_volume": 0, "reasons": {}}
REPLAY PASS: Silver, quarantine, monthly, crossovers unchanged; no duplicate keys
```

**Caveat:** The displayed verification code in the observed run called Silver replay but did not show a separate Gold notebook invocation before the comparisons. Therefore, this demonstrates unchanged published Gold rows across the replay, but not an independently observed Gold rerun during that verification execution. Add the Gold rerun call before comparing snapshots to satisfy the assignment literally.

## 9. Submission artifacts and remaining actions

- Include final exported Databricks source notebooks `01_bronze.py`, `02_silver.py`, `03_gold.py`, and driver `00_driver.py`.
- Include `common.py`, `verification.py`, and `lake-flow.md` (renderable Mermaid).
- Include actual screenshots of the driver run, Bronze/Silver counts, monthly comparison, crossover events, and inline/replay pass messages if referenced.
- Add a `dbutils.notebook.run('/Users/mazen_mroueh@outlook.com/golden_cross/03_gold', 0, args)` call immediately after Silver replay in verification, then rerun verification and capture the output.
- Document the CSV workaround explicitly and, if strict Yahoo ingestion is required, rerun with genuine Yahoo Finance data in an environment with permitted outbound access.

This evidence is transcribed from the Databricks outputs visible in the user's browser, not from an independently executed Databricks session by Copilot.
