<div align="center">

# 🛒 Retail Demand Intelligence

### A Medallion lakehouse on Databricks that turns ~1M raw retail transactions into audited, business‑ready insight, served through an interactive Streamlit dashboard.

<p>
  <img src="https://img.shields.io/badge/Databricks-FF3621?style=for-the-badge&logo=databricks&logoColor=white" alt="Databricks">
  <img src="https://img.shields.io/badge/Apache%20Spark-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white" alt="Apache Spark">
  <img src="https://img.shields.io/badge/Delta%20Lake-00ADD4?style=for-the-badge&logoColor=white" alt="Delta Lake">
  <img src="https://img.shields.io/badge/Python-3776AB?style=for-the-badge&logo=python&logoColor=white" alt="Python">
  <img src="https://img.shields.io/badge/Streamlit-FF4B4B?style=for-the-badge&logo=streamlit&logoColor=white" alt="Streamlit">
  <img src="https://img.shields.io/badge/Plotly-3F4F75?style=for-the-badge&logo=plotly&logoColor=white" alt="Plotly">
</p>

<p>
  <img src="https://img.shields.io/badge/raw_rows-987%2C739-informational?style=flat-square" alt="raw rows">
  <img src="https://img.shields.io/badge/clean_rows-981%2C011-success?style=flat-square" alt="clean rows">
  <img src="https://img.shields.io/badge/fan--out_prevented-3%2C857_rows-critical?style=flat-square" alt="fan-out prevented">
  <img src="https://img.shields.io/badge/net_revenue-%2431.07M-blueviolet?style=flat-square" alt="net revenue">
  <img src="https://img.shields.io/badge/charts-7-orange?style=flat-square" alt="charts">
</p>

<p>
  <a href="https://medallion-retail-dashboard.streamlit.app/"><img src="https://img.shields.io/badge/%E2%96%B6%20Live%20Demo-Open%20the%20dashboard-FF4B4B?style=for-the-badge&logo=streamlit&logoColor=white" alt="Live Demo"></a>
</p>

**[🚀 Live demo](https://medallion-retail-dashboard.streamlit.app/)** · **[Key findings](#key-findings)** · **[Data](#data)** · **[Architecture](#architecture)** · **[Data quality](#data-quality)** · **[Dashboard](#dashboard)** · **[Quick start](#quick-start)** · **[ARCHITECTURE.md](ARCHITECTURE.md)**

<br>

<a href="https://medallion-retail-dashboard.streamlit.app/"><img src="results/dashboard/overview.png" alt="Retail Demand Intelligence dashboard" width="100%"></a>

<sub>👆 Click the screenshot to open the live dashboard</sub>

</div>

<br>

## ✨ Highlights

- 🥉🥈🥇 **Full Medallion pipeline**: Bronze → Silver → Gold in PySpark + Delta Lake on Unity Catalog, with lineage metadata on every raw row.
- 🧹 **Every quality decision is counted**: an 8-step audit log is persisted as `retail_silver.quality_audit`, and no row disappears silently.
- 🧨 **Fan-out bug caught and fixed**: returns are aggregated to sales-line grain *before* the join, which prevents 3,857 phantom rows.
- 🛡️ **Assertions as guardrails**: row counts can't change across joins, `net_quantity` can't go negative, and dimensions must resolve to exactly 5 regions.
- 📊 **Seven interactive charts**: filters re-aggregate pre-exported Gold data in pandas, and each chart writes its own interpretation sentence.
- 💻 **Runs anywhere**: the same notebooks run on Databricks or on a laptop through a small local runner, in about 1.5 minutes, on the real data or on a generated sample.

<a id="key-findings"></a>

## 🔍 Key findings

> All figures come from the Q1–Q9 outputs in [`results/queries/query_results.md`](results/queries/query_results.md).

<table>
<tr>
<td width="50%" valign="top">

#### 📱 Growth is all digital
In-Store still earns **53.6%** of revenue but fell **−5.1%** year over year. The Mobile App grew
**+36%** and Online **+7.9%**, for **+3.6%** in total. <sub>Q1 · Q9</sub>

</td>
<td width="50%" valign="top">

#### 🎄 One week broke the pattern
Gifts & Seasonal, week of **2024‑12‑16**: **$189.2K**, which is **3.6×** its prior 4‑week average and
**7.2×** an average week. It never repeated (2025 best week: $60.9K), which is why Dec 2025 is
−3.2% YoY. <sub>Q2 · Q7</sub>

</td>
</tr>
<tr>
<td valign="top">

#### 💎 High‑ticket beats high‑volume
Electronics Accessories ranks #1 (**$4.28M**) at ~**$37/unit**. Food & Snacks sells ~2× the units at
~$8/unit and ranks 10th. <sub>Q4</sub>

</td>
<td valign="top">

#### ↩️ Returns follow the channel
Online returns **10.1%** of lines vs **4.8%** In‑Store. The worst cell is Apparel & Accessories via
Online at **24.9%**; the best is Food & Snacks In‑Store at 1.0%. <sub>Q6</sub>

</td>
</tr>
<tr>
<td valign="top">

#### 🌙 Digital owns the night
Stores trade 08:00–21:59 and peak at **13:00**. Online peaks at **21:00** and the Mobile App at
**22:00**. **11.7%** of all revenue arrives while the stores are closed. <sub>Q3</sub>

</td>
<td valign="top">

#### 🏬 Standard stores carry the network
Standard-format stores make **54.1%** of revenue and Express stores 5.6%. **Northeast Standard** is
the largest cell at $6.18M. <sub>Q5</sub>

</td>
</tr>
<tr>
<td colspan="2" valign="top">

#### 📦 Part of the inventory risk is invisible
**46 SKUs** sit at or below their reorder point. Another **24 SKUs** have no reorder point at all,
which leaves **52,935 sales lines (5.4%)** with an *unknown* reorder status. The pipeline keeps them as
`NULL` instead of calling them safe. <sub>Q8</sub>

</td>
</tr>
</table>

**💡 What I'd recommend**

1. **Pre‑position Gifts & Seasonal stock ahead of mid‑December**, using the weekly anomaly model in Chart 7.
2. **Attack Online apparel returns first** (sizing guidance, product content). That segment returns a quarter of its lines.
3. **Treat the 24 SKUs without a reorder point as a data ticket**, not as "no action needed".

<a id="data"></a>

## 📦 Data

A synthetic omnichannel retail dataset covering **January 2024 to December 2025**. It has 60 stores in
5 US regions, three channels (In-Store, Online, Mobile App) and 600 SKUs in 12 categories.

```
final_project_retail/
├── transactions/
│   ├── transactions_2024_Q1.parquet
│   ├── …                              one file per quarter
│   └── transactions_2025_Q4.parquet
├── products.parquet
├── stores.parquet
└── returns.parquet
```

| File | Grain | Columns | Rows |
|---|---|---|--:|
| `transactions/*.parquet` (8 files) | one sales line (invoice × SKU) | `InvoiceNo` `StockCode` `Quantity` `InvoiceDate` `UnitPrice` `CustomerID` `StoreID` `Channel` | 987,739 |
| `products.parquet` | one version of a SKU (`LastUpdated`) | `StockCode` `Description` `Category` `UnitCost` `ListPrice` `ReorderPoint` `StockOnHand` `IsActive` | 624 rows · 600 SKUs |
| `stores.parquet` | one version of a store (`LastUpdated`) | `StoreID` `StoreName` `City` `State` `Region` `StoreType` `SquareFeet` `OpenDate` | 63 rows · 60 stores |
| `returns.parquet` | one return event | `ReturnID` `OriginalInvoiceNo` `StockCode` `Quantity` `ReturnDate` `ReturnReason` `ReturnChannel` `RefundAmount` | 73,617 |

**The raw data has deliberate quality problems.** It includes non-positive quantities and prices,
dates in 1970, 2023 and 2026, and guest checkouts with no `CustomerID`. The dimension tables have stale
duplicate rows with inconsistent casing and trailing spaces. Some sales use codes that are not in the
catalog (postage, fees, adjustments), and some SKUs have no `ReorderPoint`. Some lines are returned
across several events, and some returns point at invoices that don't exist. The
[Data quality](#data-quality) section counts how each one is handled.

**The raw files are not in this repo.** `.gitignore` blocks `*.parquet`. Everything derived from them
is committed: the Gold exports the dashboard reads (`app/data/`), and the row counts, query results and
screenshots in [`results/`](results/). The pipeline runs on any folder with the layout and schema above.

> [!TIP]
> **No dataset? Generate one.** `python local/make_sample_data.py` writes a ~24K-line sample in under a
> second, using the exact Parquet schema above. It plants every quality problem listed, in small
> numbers, so all audit steps and assertions are exercised. Its figures are not the ones in this README.
> Exports from a sample run go to `local/_sample_exports/`, never to `app/data/`. See [Quick start](#quick-start).

<a id="architecture"></a>

## 🏗️ Architecture

```mermaid
flowchart LR
    RAW[("📦 Raw Parquet<br/>8 quarterly files<br/>+ products · stores · returns")]

    subgraph BRONZE["🥉 Bronze · faithful copy"]
        B["transactions 987,739<br/>products 624 · stores 63<br/>returns 73,617<br/><i>+ _ingest_timestamp · _source_file · _batch_id</i>"]
    end

    subgraph SILVER["🥈 Silver · cleaned & conformed"]
        S["unified_txns 981,011<br/>products 600 · stores 60<br/>quality_audit 8 steps"]
    end

    subgraph GOLD["🥇 Gold · business-ready"]
        G1["retail_analytics<br/>981,011 · 13 derived cols"]
        G2["store_performance<br/>1,440 store-months"]
        G3["category_trends<br/>1,260 category-weeks"]
    end

    Q["🔎 Q1–Q9<br/>Spark SQL"]
    CSV["📄 6 CSV exports<br/>~85 KB"]
    APP["📊 Streamlit<br/>dashboard"]

    RAW -->|01_bronze_ingestion| B
    B -->|02_silver_transform| S
    S -->|03_gold_aggregate| G1
    G1 --> G2
    G1 --> G3
    G1 & G2 & G3 -->|04_query| Q
    Q --> CSV --> APP

    style BRONZE fill:#f6e7d8,stroke:#b87333,color:#3b2a1a
    style SILVER fill:#eceff1,stroke:#90a4ae,color:#263238
    style GOLD fill:#fff4cc,stroke:#d4a017,color:#4a3b00
```

| Layer | What it does | Key design choice |
|---|---|---|
| 🥉 **Bronze** | Loads the source files unchanged and adds lineage columns. Transactions are partitioned by `year`/`month`. | No filtering at all: bad rows stay visible (even as 1970 / 2026 partitions) so Silver can count them. |
| 🥈 **Silver** | Profiles the data, applies the quality rules, dedupes dimensions and integrates returns. | Returns are aggregated to line grain *before* the left join, and every step is written to the audit log. |
| 🥇 **Gold** | A wide fact table with 13 derived columns, plus store-month and category-week aggregates. | Every business definition is computed once, so queries and the app never re-implement it. |
| 🔎 **Serving** | Runs Q1–Q9 and exports six small CSVs at a grain finer than the charts. | Rates are exported as counts, so filtered rates stay exact (no average of averages). |

> 📖 The full reasoning (layer contracts, column definitions, what breaks without each decision) is in **[ARCHITECTURE.md](ARCHITECTURE.md)**.

<a id="data-quality"></a>

## 🧹 Data quality

```mermaid
flowchart LR
    A["987,739<br/>Bronze lines"] -->|"−3,457<br/>Quantity ≤ 0"| B["984,282"]
    B -->|"−2,469<br/>UnitPrice ≤ 0"| C["981,813"]
    C -->|"−802<br/>date outside 2024–25"| D["✅ 981,011<br/>clean sales lines"]
    style D fill:#d9f2e3,stroke:#2e7d32,color:#1b3d20
```

| # | Rule | Rows affected | Decision |
|:-:|---|--:|---|
| 1 | `Quantity <= 0` | 3,457 | 🗑️ drop |
| 2 | `UnitPrice <= 0` | 2,469 | 🗑️ drop |
| 3 | `InvoiceDate` outside 2024–2025 | 802 | 🗑️ drop |
| 4 | `CustomerID IS NULL` | 194,646 | ✅ keep, flag `is_guest` (guest checkout is a real sale) |
| 5 | Duplicate / stale product rows | 24 | 🔁 keep the latest `LastUpdated` per SKU |
| 6 | Duplicate / stale store rows | 3 | 🔁 keep latest, trim and standardise text, **assert exactly 5 regions** |
| 7 | StockCode not in catalog | 5,922 | ✅ keep: postage, fees and adjustments are real money |
| 8 | Orphan returns | 220 | 🚫 excluded by the left join, counted |

<details>
<summary><b>🧨 The fan-out bug, and why aggregating first fixes it</b></summary>
<br>

Returns are recorded per **event**, and one sales line can be returned in 2–3 separate events. Joining
the events directly repeats the sales line once per event:

```mermaid
flowchart LR
    S["🧾 Sales line<br/>INV1000062 · 22333A<br/>qty 3, returned in 3 events"]
    subgraph NAIVE["❌ Join raw events: 3 rows, total net 6"]
        N1["copy 1 · returned 1 · net 2"]
        N2["copy 2 · returned 1 · net 2"]
        N3["copy 3 · returned 1 · net 2"]
    end
    subgraph FIXED["✅ Aggregate first: 1 row, net 0"]
        F["1 row · returned 3 · net 0"]
    end
    S --> N1
    S --> N2
    S --> N3
    S ==> F
    style NAIVE fill:#fdecea,stroke:#c62828,color:#5f1212
    style FIXED fill:#e8f5e9,stroke:#2e7d32,color:#1b3d20
```

Across the dataset, the naive join produces **984,868** rows instead of **981,011**: 3,857 phantom lines
that would inflate line counts, units and revenue, and make `net_quantity` wrong. After aggregation, two
assertions guard the join: the row count is unchanged and no line has `net_quantity < 0`.

</details>

<details>
<summary><b>🧮 The 13 derived columns in <code>retail_gold.retail_analytics</code></b></summary>
<br>

| Group | Columns |
|---|---|
| 🗓️ Temporal | `invoice_date` · `invoice_year` · `invoice_month` · `invoice_month_name` · `invoice_dayofweek` (Mon = 1 … Sun = 7) · `invoice_hour` · `day_type` |
| 💵 Financial | `revenue = ROUND(net_quantity × UnitPrice, 2)` · `gross_revenue = ROUND(Quantity × UnitPrice, 2)` |
| 🚩 Flags | `is_return` · `has_partial_return` · `fully_returned` · `at_reorder_point` (stays `NULL` when stock data is missing) |

The Spark session is pinned to **UTC** in notebooks 01–03, because `InvoiceDate` is stored in UTC and
represents local shopping time. Any other time zone would shift `invoice_hour` and the year boundaries.

</details>

<a id="dashboard"></a>

## 🖥️ Dashboard

**▶ Try it live: [medallion-retail-dashboard.streamlit.app](https://medallion-retail-dashboard.streamlit.app/)**

The app reads only the pre-exported CSVs in `app/data/`, with **no live warehouse connection** and **no
secrets**. Sidebar filters are applied *before* aggregation, so one click re-aggregates every chart that
depends on it.

<table>
  <tr>
    <td width="50%"><img src="results/dashboard/chart1_channel_revenue.png" alt="Chart 1"><p align="center"><b>① Revenue by Channel</b></p></td>
    <td width="50%"><img src="results/dashboard/chart2_monthly_trend.png" alt="Chart 2"><p align="center"><b>② Monthly Revenue Trend</b></p></td>
  </tr>
  <tr>
    <td><img src="results/dashboard/chart3_hourly_demand.png" alt="Chart 3"><p align="center"><b>③ Hour-of-Day Demand Curve</b></p></td>
    <td><img src="results/dashboard/chart4_top_categories.png" alt="Chart 4"><p align="center"><b>④ Top 10 Revenue Categories</b></p></td>
  </tr>
  <tr>
    <td><img src="results/dashboard/chart5_store_heatmap.png" alt="Chart 5"><p align="center"><b>⑤ Store Performance Heatmap</b></p></td>
    <td><img src="results/dashboard/chart6_return_heatmap.png" alt="Chart 6"><p align="center"><b>⑥ Return Rate Heatmap</b></p></td>
  </tr>
  <tr>
    <td colspan="2"><img src="results/dashboard/chart7_anomaly.png" alt="Chart 7"><p align="center"><b>⑦ Anomaly Highlight</b>: weekly revenue vs. the prior 4-week mean</p></td>
  </tr>
</table>

| 🎛️ Filter | Drives |
|---|---|
| Year | KPI row, Charts 1–7, YoY |
| Channel | KPI row, Charts 1–4 and 6, YoY |
| Category | Charts 4 and 6, reorder table |
| Region | Chart 5 |
| Anomaly category | Chart 7 (default: Gifts & Seasonal) |

<a id="quick-start"></a>

## 🚀 Quick start

> The raw dataset is not committed (see [Data](#data)). Use your own copy, or generate a synthetic sample.

<details open>
<summary><b>💻 Run locally (no Databricks account needed)</b></summary>
<br>

Requires **Java 17+** and **Python 3.10+**.

```bash
python -m venv .venv && source .venv/bin/activate
```

```bash
pip install -r local/requirements.txt -r app/requirements.txt
```

```bash
python local/run_pipeline.py --src /path/to/final_project_retail
```

```bash
streamlit run app/app.py
```

**No dataset?** Generate the synthetic sample and run the same pipeline on it:

```bash
python local/make_sample_data.py
```

```bash
python local/run_pipeline.py --src local/_sample_data/final_project_retail
```

```bash
RETAIL_APP_DATA=local/_sample_exports streamlit run app/app.py
```

The sample folder carries a `_SAMPLE_DATA` marker, so the runner writes its exports to
`local/_sample_exports/` and the committed `app/data/` stays untouched. Without `RETAIL_APP_DATA`,
the app shows the real results.

`local/run_pipeline.py` provides the Databricks globals (`spark`, `display`). Before running each
notebook it rewrites it in memory: Volume paths become local paths, `workspace.retail_*` becomes
`retail_*`, and `%sql` cells become `spark.sql()` calls. The files on disk are never changed. Tables
persist in a local metastore, so a single layer can be re-run: `python local/run_pipeline.py --src ... 03 04`.

</details>

<details>
<summary><b>☁️ Run on Databricks (Free Edition or any Unity Catalog workspace)</b></summary>
<br>

1. Create the schema and volume, then upload the data to
   `/Volumes/workspace/retail/raw/final_project_retail/`. Keep the `transactions/` sub-folder.
   ```sql
   CREATE SCHEMA IF NOT EXISTS workspace.retail;
   CREATE VOLUME IF NOT EXISTS workspace.retail.raw;
   ```
2. Import the notebooks (**Workspace → Import → File**), or clone this repo as a **Git folder**.
3. Attach serverless compute and run `01` → `02` → `03` → `04`. The assertions stop the run at the
   first broken invariant.
4. Copy the exports into the app:
   ```bash
   databricks fs cp -r dbfs:/Volumes/workspace/retail/raw/app_exports ./app/data --overwrite
   ```

`01_bronze_ingestion.py` runs with `RESET = True` (development mode): it drops the Bronze tables before
re-ingesting, so a re-run never duplicates rows. Silver and Gold always overwrite their tables.

</details>

<details>
<summary><b>🌐 Deploy the dashboard</b></summary>
<br>

Streamlit Community Cloud → **Create app** → this repository, branch `main`, main file `app/app.py`.
The app needs no secrets. Every push to `main` redeploys it. The live instance is at
<https://medallion-retail-dashboard.streamlit.app/>; the same URL is in [`app_url.txt`](app_url.txt).

</details>

## 📁 Project structure

```
📦 Medallion-Streamlit
├── 📓 notebooks/                  Databricks source-format notebooks
│   ├── 01_bronze_ingestion.py     raw Parquet → retail_bronze.*
│   ├── 02_silver_transform.py     profiling, quality rules, dedupe, returns, quality_audit
│   ├── 03_gold_aggregate.py       retail_analytics · store_performance · category_trends
│   └── 04_query.py                Q1–Q9 (%sql) + CSV exports
├── 📊 app/
│   ├── app.py                     Streamlit dashboard
│   ├── data/*.csv                 Gold exports read by the app
│   └── requirements.txt
├── 💻 local/
│   ├── run_pipeline.py            run the notebooks on local PySpark + Delta
│   ├── make_sample_data.py        synthetic sample with the same schema
│   └── requirements.txt
├── 🧾 results/
│   ├── pipeline/                  pipeline_results.md + row counts, schemas, samples
│   ├── queries/                   query_results.md + Q1–Q9 screenshots
│   └── dashboard/                 chart screenshots
├── 📐 ARCHITECTURE.md             design decisions and expected numbers
├── 🔗 app_url.txt                 URL of the deployed dashboard
└── 📘 README.md
```

## 🧾 Results & evidence

| | Page | What's inside |
|:-:|---|---|
| 🏗️ | [`results/pipeline/pipeline_results.md`](results/pipeline/pipeline_results.md) | Row counts, schemas, samples and the quality audit for every layer, as screenshot + table |
| 🔎 | [`results/queries/query_results.md`](results/queries/query_results.md) | Q1–Q9: SQL, screenshot and full output |
| 📊 | [`results/dashboard/`](results/dashboard/) | Every chart, captured from the running app |

The tables come from a full end-to-end run on the source data, and they match the Databricks
screenshots value for value.

## 🧰 Tech stack

| Area | Tools |
|---|---|
| Compute & storage | Databricks (serverless, Unity Catalog) · Apache Spark 4 · Delta Lake 4 |
| Transformation | PySpark DataFrame API · window functions · Spark SQL |
| Serving & viz | pandas · Plotly · Streamlit (Community Cloud) |
| Local dev | PySpark + delta-spark · Derby metastore · Playwright for screenshots |

<br>

<div align="center">

<sub>Built by <a href="https://github.com/shuaixia117">@shuaixia117</a></sub>

</div>
