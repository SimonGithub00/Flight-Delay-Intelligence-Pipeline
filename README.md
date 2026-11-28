<p align="center">
  <img src="assets/banner.svg" alt="Flight Delay Intelligence Pipeline" width="100%">
</p>

# Flight Delay Intelligence Pipeline

An end-to-end **Bronze → Silver → Gold** medallion pipeline on Databricks that turns raw US domestic flight records (BTS on-time data, January 2024) into validated Delta tables, two AI/BI dashboards and a natural-language Genie space.
It simulates daily file arrival and refreshes incrementally with `MERGE INTO`, so one validated Silver record serves three consumers with different needs: airport operations (daily KPIs), network planning (weekly route reliability) and analysts asking ad hoc questions without writing SQL.

![Databricks](https://img.shields.io/badge/Databricks-FF3621?style=flat&logo=databricks&logoColor=white)
![Apache Spark](https://img.shields.io/badge/PySpark-E25A1C?style=flat&logo=apachespark&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta_Lake-00ADD4?style=flat&logo=delta&logoColor=white)
![Python](https://img.shields.io/badge/Python-3776AB?style=flat&logo=python&logoColor=white)
![SQL](https://img.shields.io/badge/Spark_SQL-4479A1?style=flat&logo=databricks&logoColor=white)
![Jupyter](https://img.shields.io/badge/Notebooks-F37626?style=flat&logo=jupyter&logoColor=white)

---

## Features

- **Medallion architecture:** append-only Bronze CSVs (one folder per day), a typed and deduplicated Silver Delta table partitioned by `fl_date`, and two consumer-shaped Gold tables.
- **Incremental refresh:** `04_daily_refresh` lands the next day's file and merges it into Silver with `MERGE INTO` (corrected re-deliveries update, new rows insert), then recomputes Gold.
- **Data-quality quarantine:** rejected rows are not dropped silently. They get a `rejection_reason` and go to a `silver_quarantine` table for auditing.
- **Consumer-shaped Gold:** `gold_daily_airport_kpis` (airport × day) and `gold_weekly_route_reliability` (route × carrier × week), including a composite `reliability_score`.
- **Network analytics:** exact directed betweenness centrality (Brandes' algorithm) over the route graph, combined with reliability into a `criticality_risk_index`.
- **Two AI/BI dashboards:** Airport Operations (daily) and Network Planning (weekly), with global filters applied *before* aggregation so metrics recalculate correctly.
- **Genie space:** natural-language Q&A over the Gold tables, with five verified sample answers in [`Genie_answers/`](Genie_answers/).

### Silver validation rules

| Rule | Logic |
|---|---|
| Type casting | Columns are cast to declared types (int, double, date) |
| Null key check | Rows with null `fl_date`, `origin`, `dest`, or `op_unique_carrier` are quarantined |
| Consistency check | Non-cancelled flights (`cancelled = 0`) without `dep_delay` are quarantined |
| Deduplication | Natural key: `(fl_date, op_unique_carrier, op_carrier_fl_num, origin, dest, crs_dep_time)` |

---

## Visualization

### Architecture and data flow

```mermaid
flowchart TD
    A["archive/flight_data_2024.csv"] -->|"01_setup_bronze (one-time split)"| B["staging/<br/>31 daily CSV folders"]
    B -->|"seed days 01–05, then 1 day per refresh"| C["Bronze<br/>bronze/flights/YYYY-MM-DD/"]
    C -->|"02_silver_build (initial)<br/>04_daily_refresh (MERGE INTO)"| D[("Silver<br/>silver_flights<br/>Delta, partitioned by fl_date")]
    C -.->|rejected rows| Q[("silver_quarantine")]
    D -->|"03_gold_build / 04_daily_refresh"| E[("Gold<br/>gold_daily_airport_kpis")]
    D -->|"03_gold_build / 04_daily_refresh"| F[("Gold<br/>gold_weekly_route_reliability")]
    D -->|"05_analytics_queries"| G["vw_dashboard_flights<br/>flight-grain view"]
    D -->|"05_analytics_queries (Brandes)"| H[("gold_airport_betweenness_centrality")]
    E --> I["Airport Operations Dashboard<br/>(daily)"]
    G --> I
    F --> J["Network Planning Weekly Report"]
    G --> J
    H --> J
    E & F & G & H --> K["Genie Space<br/>(ad hoc natural-language questions)"]
```

### Screenshots

**Airport Operations Dashboard**

![Airport Operations Dashboard](assets/screenshots/airport_operations_dashboard.png)

**Network Planning Weekly Report**

![Network Planning Weekly Report](assets/screenshots/network_planning_dashboard.png)

More: Genie answers in [`Genie_answers/`](Genie_answers/) and the full write-up with design decisions in [`Project_Report.pdf`](Project_Report.pdf).

---

## Getting Started

### Prerequisites

- A Databricks Free Edition workspace (free at [databricks.com](https://www.databricks.com); serverless compute, no cluster setup needed).
- The source file `flight_data_2024.csv` (2024 BTS on-time performance data), available on [Kaggle](https://www.kaggle.com/datasets/hrishitpatil/flight-data-2024). The pipeline filters it to January 2024 (547,271 rows).

### Install

1. In Databricks, go to **Catalog → workspace → default → Volumes** and create a Volume named `flight_delay_pipeline`.
2. Inside it, create a folder `archive` and upload `flight_data_2024.csv`, so it is reachable at
   `/Volumes/workspace/default/flight_delay_pipeline/archive/flight_data_2024.csv`.
3. **Workspace → Import** the five notebooks `01_…` to `05_…` from this repository.

### Run

| Step | Notebook | What it does | Expected result |
|---|---|---|---|
| 1 | `01_setup_bronze` (once) | Splits January into 31 daily CSVs in `staging/`, seeds days 01–05 into `bronze/flights/` | 31 staging folders, 5 Bronze folders |
| 2 | `02_silver_build` (once) | Validates, quarantines and deduplicates Bronze into `silver_flights` | 90,937 Silver rows |
| 3 | `03_gold_build` (once) | Builds both Gold tables | 1,634 daily / 8,627 weekly rows |
| 4 | `04_daily_refresh` with `NEXT_DAY = 2024-01-06` | Lands day 06, `MERGE INTO` Silver, recomputes Gold | 107,887 / 1,963 / 8,914 rows |
| 5 | `04_daily_refresh` with `NEXT_DAY = 2024-01-07` | Second incremental refresh (continue up to `2024-01-31`) | 126,699 / 2,290 / 9,032 rows |
| 6 | `05_analytics_queries` | Creates `vw_dashboard_flights`, computes centrality, holds all dashboard SQL | View + centrality table |

**Dashboards:** go to **Dashboards → Import dashboard** and upload [`Dashboard/Dashboards.lvdash.json`](Dashboard/Dashboards.lvdash.json). It binds to `workspace.default` automatically.

**Genie (optional):** go to **+ New → Genie Space** and attach `gold_daily_airport_kpis`, `gold_weekly_route_reliability`, `vw_dashboard_flights` and `gold_airport_betweenness_centrality`. Example questions:
*"Which airport had the highest cancellation rate?"*, *"Which carrier is most reliable on long-haul routes?"*, *"Show the top 10 routes by average arrival delay."*

> Re-run `05_analytics_queries` after each refresh so the dashboard view and centrality table reflect the latest Silver data. The table at the end of `03_gold_build` explains how a production setup would differ (Auto Loader/file-arrival triggers, Unity Catalog governance, incremental Gold).

---

## Project Structure

```text
Flight-Delay-Intelligence-Pipeline/
├── 01_setup_bronze.ipynb          # One-time: split source into daily staging CSVs and seed Bronze
├── 02_silver_build.ipynb          # One-time: validate, quarantine and dedupe Bronze into the Silver Delta table
├── 03_gold_build.ipynb            # One-time: build both Gold tables, plus the production-reality discussion
├── 04_daily_refresh.ipynb         # Per new day: land file, MERGE INTO Silver, recompute Gold
├── 05_analytics_queries.ipynb     # Dashboard view, betweenness centrality, all dashboard and Genie SQL
├── Dashboard/
│   └── Dashboards.lvdash.json     # Databricks AI/BI export of both dashboards (importable)
├── Genie_answers/                 # PDF exports of five verified Genie natural-language answers
├── assets/
│   ├── banner.svg                 # README banner
│   └── screenshots/               # Dashboard screenshots used in this README
├── Project_Report.pdf             # Full write-up: business problem, architecture, design decisions
├── LICENSE                        # Proprietary license, all rights reserved
└── README.md                      # You are here
```

---

## License

Copyright (c) 2026. All rights reserved.
This is proprietary software. See [LICENSE](LICENSE) for details. No use, copying, modification or distribution without prior written permission.
