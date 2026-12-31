# Lake Flow: Golden Crosses Databricks Pipeline

## Executed pipeline and provenance

This diagram describes the **actual successful CSV-based run**, not a live Yahoo Finance fetch. The original Yahoo Finance API ingestion was attempted but failed because Databricks Serverless could not resolve the Yahoo Finance hostnames. Historical OHLCV CSV files from the public **Pubmarks** dataset were downloaded separately and uploaded to a Unity Catalog volume. The original assignment calls for live Yahoo Finance ingestion, so this is a documented deviation.

- **Catalog:** `workspace`
- **Schema:** `default`
- **Prefix:** `gc_mazen_01`
- **Source field:** `pubmarks`
- **Input dates:** 2023-01-01 inclusive to 2026-01-01 exclusive
- **Tickers:** AAPL, MSFT, NVDA
- **Bronze batch ID:** `7698ee77-9808-43df-a7c6-584e2f200c72`
- **Observed result:** 2,256 accepted Silver bars, 0 quarantined bars, 0 zero-volume warnings, 12 crossover events

## Renderable Mermaid flow diagram

```mermaid
flowchart TD
    Y["Yahoo Finance API (required by assignment)"]
    N["Databricks Serverless DNS failure (live download unavailable)"]
    P["Pubmarks daily OHLCV CSV files (actual fallback source)"]
    U["Unity Catalog volume: workspace.default.stock_data (AAPL.csv, MSFT.csv, NVDA.csv)"]
    D["00_driver: one entry point; fail-fast sequential execution"]
    B["01_bronze: read CSV, date filter, assign source=pubmarks and batch_id"]
    BT[("workspace.default.gc_mazen_01_bronze")]
    S["02_silver: read only Bronze batch_id"]
    X["Collapse exact duplicate rows"]
    V["1. Baseline row validation"]
    W["2. Weekend-session validation"]
    F["3. Fractional-volume validation"]
    C["4. Conflict detection by bar key"]
    Q[("workspace.default.gc_mazen_01_quarantine")]
    Z["Count accepted zero-volume bars; report warning, do not reject"]
    ST[("workspace.default.gc_mazen_01_silver")]
    M["Monthly aggregation: observed_sessions, total_volume, average_close"]
    A["Daily observed-session 50/200 SMAs; compare prior vs current session"]
    GM[("workspace.default.gc_mazen_01_gold_monthly")]
    GC[("workspace.default.gc_mazen_01_gold_crossovers")]
    R["verification: compare published tables; replay Silver then Gold using saved batch_id"]

    Y -->|"attempted"| N
    N -.->|"documented CSV workaround"| P
    P --> U
    D --> B
    U --> B
    B --> BT
    BT -->|"batch_id handoff via driver"| S
    S --> X --> V
    V -->|"invalid_bar; batch_id"| Q
    V -->|"passes"| W
    W -->|"weekend_session; batch_id"| Q
    W -->|"passes"| F
    F -->|"fractional_volume; batch_id"| Q
    F -->|"passes"| C
    C -->|"conflicting_bar; batch_id"| Q
    C -->|"accepted"| Z
    Z -->|"warning count is informational"| ST
    ST --> M --> GM
    ST --> A --> GC
    D -->|"runs after Bronze"| S
    D -->|"runs after Silver succeeds"| M
    D -->|"runs after Silver succeeds"| A
    BT -.-> R
    ST -.-> R
    Q -.-> R
    GM -.-> R
    GC -.-> R
```

## Required example traces (inline synthetic Spark tests, not live rows)

### Rejected weekend bar with fractional volume

- Source: `pubmarks`; symbol: `AAPL`; interval: `1d`; date: **2025-01-04 (Saturday)**; volume: **2.5**; synthetic `batch_id=inline`.
- Baseline numeric checks pass. The **weekend check runs before fractional-volume validation**, so the row receives exactly one reason: `weekend_session`.
- Destination: **quarantine**, with rejection reason and batch ID. It does **not** enter Silver or either Gold output.

### Accepted zero-volume bar

- Source: `pubmarks`; symbol: `AAPL`; interval: `1d`; date: **2025-01-07 (Tuesday)**; volume: **0**; synthetic `batch_id=inline`.
- Passes baseline, weekend, fractional-volume, and conflict checks.
- Emits **one zero_volume warning** in the inline batch but remains accepted in Silver.
- Feeds monthly Gold, contributing **one observed session** and **zero total volume**; also remains eligible for the daily SMA series.

### Rejected weekday fractional-volume bar

- Source: `pubmarks`; symbol: `AAPL`; interval: `1d`; date: **2025-01-06 (Monday)**; volume: **2.5**; synthetic `batch_id=inline`.
- Passes baseline and weekend checks, then receives `fractional_volume` and goes to quarantine only.

## Gold crossover definitions

- Partition by `(source, symbol, bar_interval)` and order by `bar_date`.
- `sma_50` and `sma_200` use **50 and 200 accepted observed sessions**, including the current bar, with no partial windows.
- First full 200-session average: session 200. Earliest eligible crossover: session 201.
- **Golden cross:** prior SMA 50 <= prior SMA 200, current SMA 50 > current SMA 200.
- **Death cross:** prior SMA 50 >= prior SMA 200, current SMA 50 < current SMA 200.
- Current-session equality is not an event. Staying on the same strict side produces no repeat event.
- Quarantine never feeds either Gold table.

## Run and replay evidence

See `evidence.md` for the published counts, 12 crossover rows, monthly reconciliation, and inline Spark test results. The saved batch ID allows Silver replay without re-ingesting the CSVs. The diagram includes the intended Gold rerun in verification; ensure the final exported `verification.py` actually invokes `03_gold` after replaying `02_silver`.

## Source attribution

- Public CSV dataset: https://github.com/Pubmarks/datasets
- Visual in this file was generated with Microsoft Copilot. (The Mermaid diagram was authored for this submission.)
