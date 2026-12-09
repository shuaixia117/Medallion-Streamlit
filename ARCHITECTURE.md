# Architecture & Design Decisions

Every number below is printed or asserted by a notebook in `notebooks/`. The values are the same on
Databricks (screenshots) and in a local run of this repo's notebooks on the source data (tables);
both are in [`results/pipeline/pipeline_results.md`](results/pipeline/pipeline_results.md) and
[`results/queries/query_results.md`](results/queries/query_results.md).

## 1. Data flow

```
/Volumes/workspace/retail/raw/final_project_retail/          raw Parquet, never modified
  transactions/*.parquet (8 quarterly files) · products · stores · returns
        │
        │  01_bronze_ingestion.py   read unchanged, add _ingest_timestamp / _source_file / _batch_id
        ▼
workspace.retail_bronze   transactions (partitioned by year, month) · products · stores · returns
        │
        │  02_silver_transform.py   profile → 3 drop rules → guest flag → dim dedupe
        │                           → returns aggregated to line grain → left join → audit log
        ▼
workspace.retail_silver   unified_txns · products · stores · quality_audit
        │
        │  03_gold_aggregate.py     dimension joins, 13 derived columns, 2 pre-aggregated tables
        ▼
workspace.retail_gold     retail_analytics · store_performance · category_trends
        │
        │  04_query.py              Q1–Q9 (%sql cells) + 6 CSV exports
        ▼
/Volumes/workspace/retail/raw/app_exports/*.csv ──download──► app/data/*.csv ──► app/app.py (Streamlit)
```

`local/run_pipeline.py` runs the same four files on local PySpark + Delta. It rewrites the Volume paths,
the `workspace.` catalog prefix and the `%sql` cells in memory.

`local/make_sample_data.py` generates a small synthetic source folder with the same Parquet schema and
the same kinds of quality problems, so the pipeline can run end to end without the real data. Sample
folders carry a `_SAMPLE_DATA` marker, and the runner sends their exports to `local/_sample_exports/`
instead of `app/data/`. The numbers in section 9 apply to the real dataset only.

## 2. Layer contracts

| Layer  | Contract                                                              | Not allowed                                          |
| ------ | --------------------------------------------------------------------- | ---------------------------------------------------- |
| Bronze | Same rows as the source, plus provenance metadata                     | Filtering, casting, dedupe, business logic           |
| Silver | One clean row per business key at the right grain; every rule counted | Aggregation for reporting, presentation formatting   |
| Gold   | Query-ready: every derived column computed once                       | Re-implementing business logic in queries or the app |

## 3. Bronze — `01_bronze_ingestion.py`

* **Faithful copy.** Bad quantities, bad prices and out-of-range dates are all kept. Silver removes them
  with an audited count.
* **Metadata.** Every table gets three columns. `_ingest_timestamp` is `current_timestamp()`.
  `_source_file` comes from `_metadata.file_path` (the Unity Catalog–safe replacement for
  `input_file_name()`). `_batch_id` is one ID per run (`bronze_YYYYMMDD_HHMMSS`, UTC) shared by all four
  tables.
* **Partitioning.** `transactions` is partitioned by `year` / `month` derived from `InvoiceDate`. This
  allows partition pruning and also exposes the out-of-range years (1970 / 2023 / 2026) as their own
  partitions. Silver and Gold are not partitioned: at ~1M rows, partitioning would only create many small
  files.
* **Append + `mergeSchema`** simulates incremental ingestion, where new files append and new columns
  don't break the job. Plain append duplicates every row on a re-run, so during development
  `RESET = True` drops the four tables first. In production you would set `RESET = False` and only
  append new files.
* The last cell prints the four row counts, the transactions schema and rows per year.

## 4. Silver — `02_silver_transform.py`

### 4.1 Profiling first

The first cells only *measure* the data before changing it: rows failing each rule, NULL `CustomerID`,
duplicate keys in products and stores (with the dirty store rows shown side by side), `Region` values
with their string length (to expose trailing spaces), unmatched StockCodes, and the distribution of
return events per sales line. Every rule below is a response to something visible in that output.

### 4.2 Audit log

Each step appends `(step, rows_before, rows_after, rows_affected, action)` to a list. The list is
displayed (`results/pipeline/silver_quality_audit.png`) and also written to `retail_silver.quality_audit`, so every run's
quality decisions stay queryable next to the data they produced. Steps 1–4 and 7 apply to
transactions; steps 5, 6 and 8 cover the dimensions and returns.

| Step | Rule                              | Before  | After   | Affected | Action                             |
| ---- | --------------------------------- | ------- | ------- | -------- | ---------------------------------- |
| 1    | `Quantity <= 0`                   | 987,739 | 984,282 | 3,457    | drop                               |
| 2    | `UnitPrice <= 0`                  | 984,282 | 981,813 | 2,469    | drop                               |
| 3    | `InvoiceDate` outside 2024–2025   | 981,813 | 981,011 | 802      | drop                               |
| 4    | NULL `CustomerID`                 | 981,011 | 981,011 | 194,646  | retain, flag `is_guest`            |
| 5    | products duplicate rows           | 624     | 600     | 24       | keep latest `LastUpdated`          |
| 6    | stores duplicate rows             | 63      | 60      | 3        | keep latest `LastUpdated`          |
| 7    | StockCode with no product match   | 981,011 | 981,011 | 5,922    | retain, product cols NULL in Gold  |
| 8    | orphan returns (line grain)       | 69,760  | 69,540  | 220      | excluded by the left join          |

**Rule order matters for counts, not for the result.** A row can fail several rules, such as a negative
quantity *and* a zero price. Applying the rules in sequence attributes it to the first rule it fails, so
per-rule counts depend on the order while the final 981,011 does not. Overall, 6,728 lines (0.68%) are
dropped.

### 4.3 Retain, don't drop: guests and unmatched SKUs

* `CustomerID IS NULL` is a guest checkout and still valid revenue, so it is kept with `is_guest = TRUE`
  (194,646 lines, 19.8%).
* 5,922 lines use StockCodes that are not in the catalog (`POST`, `ADJUST`, `AMAZONFEE`,
  `BANK CHARGES`, …): postage, adjustments and fees. They are real money, so revenue totals keep them.
  Category-level queries (Q4, Q6, Q8 and the category exports) exclude them with
  `WHERE Category IS NOT NULL`.

### 4.4 Dimension dedupe

The source Parquet already carries numeric types (`Quantity`, `ReorderPoint`, `StockOnHand` are `int`;
prices are `double`; see `results/pipeline/pipeline_results.md`), so the dimension typing that remains is the dates.
`trim_strings()` trims every string column. `LastUpdated` (and `OpenDate` for stores) is cast from
`yyyy-MM-dd` text to `DATE` *before* ranking, so the sort compares dates, not strings. Then
`row_number() OVER (PARTITION BY key ORDER BY LastUpdated DESC) = 1` keeps the latest version per
`StockCode` / `StoreID`. `Region` is additionally `initcap`'d.

The stale 2023 store rows carried the dirty values (`ATLANTA FLAGSHIP 2`, `'southeast '`). After
dedupe and standardisation, the notebook **asserts exactly 5 regions**, so a new dirty value fails the
run loudly instead of showing up as a 6th region in the dashboard. Dedupe must happen before the Gold
joins: a dimension with two rows for one key would duplicate every matching fact row.

### 4.5 Returns integration without fan-out

`retail_bronze.returns` has one row per return *event*, and one sales line can be returned in 2–3
events. The notebook therefore aggregates to the sales-line grain `(OriginalInvoiceNo, StockCode)` first
(`returned_qty = SUM(Quantity)`, `return_events = COUNT(*)`), which turns 73,617 events into 69,760
lines. Only then does it left-join to the clean transactions:

* `returned_quantity = coalesce(returned_qty, 0)`
* `net_quantity = Quantity − returned_quantity`
* `is_return = returned_qty IS NOT NULL` (69,540 lines; 3,454 of them had more than one return event)

Two assertions guard the join: the row count is unchanged (981,011), and no line has
`net_quantity < 0`.

The notebook also runs the **control experiment**. Joining the raw events directly yields 984,868 rows,
which is **+3,857 phantom lines**, one per extra return event. That would inflate lines, units and
revenue, and make `net_quantity` wrong, because each duplicate subtracts only one event's quantity.

Orphan returns (220 lines) match no retained sale and fall out of the left join. A `left_anti` join
counts them. A return whose original sale was dropped by rules 1–3 also counts as an orphan.

All four Silver tables are written with `mode("overwrite")` + `overwriteSchema`, so a re-run is idempotent.

## 5. Gold — `03_gold_aggregate.py`

### 5.1 `retail_analytics` (981,011 rows, sales-line grain)

`unified_txns` is left-joined to `products` and `stores` (each without `LastUpdated`, to avoid a column
collision), so non-merchandise lines survive with NULL product columns. The notebook asserts that the
joins don't change the row count. It then adds the 13 derived columns:

| Group     | Column               | Definition                                                         |
| --------- | -------------------- | ------------------------------------------------------------------ |
| Temporal  | `invoice_date`       | `to_date(InvoiceDate)`                                             |
|           | `invoice_year`       | `year(InvoiceDate)`                                                |
|           | `invoice_month`      | `month(InvoiceDate)`                                               |
|           | `invoice_month_name` | `date_format(InvoiceDate, 'MMMM')`                                 |
|           | `invoice_dayofweek`  | `weekday(InvoiceDate) + 1` → 1 = Monday … 7 = Sunday               |
|           | `invoice_hour`       | `hour(InvoiceDate)`                                                |
|           | `day_type`           | `Weekend` if `invoice_dayofweek >= 6`, else `Weekday`              |
| Financial | `revenue`            | `round(net_quantity × UnitPrice, 2)`                               |
|           | `gross_revenue`      | `round(Quantity × UnitPrice, 2)`                                   |
| Flags     | `is_return`          | carried from Silver                                                |
|           | `has_partial_return` | `is_return AND returned_quantity < Quantity`                       |
|           | `fully_returned`     | `is_return AND returned_quantity = Quantity`                       |
|           | `at_reorder_point`   | `StockOnHand <= ReorderPoint`; NULL when either input is NULL      |

* **Monday = 1.** Spark's `dayofweek()` returns 1 for *Sunday*. `weekday()` is 0-based from Monday, so
  `weekday() + 1` gives the ISO-style convention (Monday = 1 … Sunday = 7) directly. The notebook prints the value for 2024-01-01
  (a Monday) as a check: `1`.
* **`at_reorder_point` keeps NULL.** There is no `coalesce`. 24 Silver products (25 Bronze rows) have no
  `ReorderPoint`; for them the risk is *unknown*, not *false*. Coalescing to FALSE would tell the business
  "no reorder needed". Q8's `WHERE at_reorder_point = TRUE` excludes unknowns correctly.
* **Time zone.** `InvoiceDate` is stored in UTC and represents local shopping time. Notebooks 01, 02
  and 03 set `spark.sql.session.timeZone = UTC` explicitly instead of relying on the workspace default.
  Every step that reads `InvoiceDate` depends on it: the Bronze partitions, the Silver 2024–2025 filter,
  and the Gold `invoice_*` columns. Any other session time zone would shift `invoice_hour` (Chart 3) and
  move rows across year/month boundaries.

### 5.2 `store_performance` (1,440 rows = 60 stores × 24 months)

* `monthly_revenue` is the sum of `revenue`.
* `return_rate` is the share of lines with `is_return` (`avg(cast(is_return as int))`, 4 dp).
* `regional_median_revenue` is the exact `median()` of store-month revenue within the same region and
  month. It is computed as a small aggregate (5 regions × 24 months) and joined back.
* `vs_regional_median_pct` is `(monthly_revenue − median) / median × 100`, which flags stores far
  above or below their regional peers.

### 5.3 `category_trends` (1,260 rows = 12 categories × 105 weeks)

`week_start` is `date_trunc('week', InvoiceDate)`, i.e. the Monday of the week. The rolling averages
use `rowsBetween(-3, 0)` per category (the current week plus the 3 preceding ones). A row-based window
equals four *calendar* weeks only if no week is missing. That holds here: 1,260 = 12 × 105, so every
category has every week.

Two edge cases are worth knowing:

* The first three weeks average fewer than 4 weeks.
* The last week (starting 2025-12-29) has only 3 days. The app excludes it from anomaly detection.

### 5.4 Why materialise in Gold

Every query, export and chart reads the same precomputed columns, so definitions like Monday = 1 or the
revenue formula exist in exactly one place and cannot drift. The two aggregates are tiny, which keeps Q5
and Q7 cheap. Gold is a deterministic function of Silver, so `overwrite` + `overwriteSchema` makes a
rebuild idempotent.

## 6. Queries and exports — `04_query.py`

Q1–Q9 are the nine analysis queries, one `%sql` cell each (screenshots in
`results/queries/`). The last cell exports six CSVs. Each is kept at a grain finer than its
chart, with `invoice_year`, `Channel` and `Category` as columns, so the app can filter first and
aggregate second. The ~1M-row fact table is never exported.

| File                    | Grain                     | Columns                                                         | Used by             |
| ----------------------- | ------------------------- | --------------------------------------------------------------- | ------------------- |
| `channel_month.csv`     | year × month × channel    | lines, units, revenue                                           | KPIs, Charts 1–2, YoY |
| `hour_channel.csv`      | year × hour × channel     | transactions, revenue                                           | Chart 3             |
| `category_channel.csv`  | year × channel × category | lines, return_lines, units, revenue                             | KPI return rate, Charts 4, 6 |
| `store_region_type.csv` | year × region × store type | revenue                                                        | Chart 5             |
| `category_weekly.csv`   | category × week           | weekly_revenue, weekly_units, rolling_4wk_avg_revenue           | Chart 7             |
| `reorder_alerts.csv`    | SKU (Q8 top 20)           | StockCode, Description, Category, ReorderPoint, net_sold        | reorder table       |

**Rates are exported as counts.** `category_channel` carries `return_lines` and `lines`, not a
precomputed rate. After filtering, the app computes `Σreturn_lines / Σlines`. Averaging precomputed
rates would weight a tiny segment the same as a huge one.

The three revenue exports that cover all lines (`channel_month`, `hour_channel`, `store_region_type`)
each sum to the Gold total of **$31,069,016.81**.

## 7. App — `app/app.py`

* **No live warehouse connection.** Serverless compute and SQL warehouses stop when idle, a live
  connection needs a token that must never be committed, and a failed connection would leave the
  dashboard with no charts. Pre-exported CSVs make the app fast, free to host and reliable.
* Files load once with `@st.cache_data` from `Path(__file__).parent / "data"`. This works locally and on
  Streamlit Community Cloud, which runs from the repo root. The `RETAIL_APP_DATA` environment variable points the
  app at another export folder, for example a sample run.
* **Filter → mask → `groupby` → Plotly.** Every interpretation sentence is an f-string over the same
  filtered frame, so it stays correct for any filter combination.
* **Filter scope** follows the export grain:
  * Year and Channel drive the KPI row and Charts 1–4, 6.
  * Year drives Charts 5 and 7 (`store_performance` and `category_trends` have no channel column).
  * Region drives Chart 5, and Category drives Charts 4, 6 and the reorder table.
  * The reorder table is Q8's top 20 over the full period, so it does not react to Year or Channel.
* **KPI return rate** comes from `category_channel` (merchandise lines only), because `channel_month`
  carries no return counts. The caption says so.
* **Chart 7 anomaly rule.** A week is anomalous if its revenue is ≥ 2× the mean of the **four preceding**
  weeks and ≥ 2× the category's average week. The baseline excludes the week itself, so a spike cannot
  inflate its own baseline. The partial final week is excluded. Scores are computed on the full series
  before the Year filter, so a week's score doesn't depend on the filter.

## 8. Key decisions at a glance

| Decision                                              | What would break without it                                                   |
| ----------------------------------------------------- | ----------------------------------------------------------------------------- |
| Aggregate returns to line grain before the join       | +3,857 phantom lines; inflated lines, units, revenue; wrong `net_quantity`     |
| Dedupe dimensions by latest `LastUpdated` (as DATE)   | Duplicate keys fan out fact rows in the Gold joins                            |
| Assert exactly 5 regions after standardising          | A dirty value silently becomes a 6th region in Chart 5                        |
| Keep guests and unmatched SKUs                        | Real revenue disappears from totals                                           |
| `weekday() + 1` for day of week                       | Saturday/Sunday misclassified, so `day_type` is wrong                         |
| Leave `at_reorder_point` NULL when inputs are missing | SKUs with unknown stock reported as safely stocked                            |
| Explicit UTC session time zone (01–03)                | `invoice_hour` shifts, Chart 3 shows the wrong demand curve                    |
| Persist the audit log as `retail_silver.quality_audit` | Quality decisions only visible in one notebook run's output                  |
| `RESET` before Bronze append; overwrite in Silver/Gold | Re-running a notebook duplicates every row                                   |
| Export counts, not rates                              | Filtered return rates become unweighted averages                              |
| Pre-exported CSVs instead of a live connection        | Idle warehouse or missing token leaves the app empty                          |

## 9. Expected results

| Check                                                      | Value                                   |
| ---------------------------------------------------------- | --------------------------------------- |
| Bronze transactions / products / stores / returns          | 987,739 / 624 / 63 / 73,617             |
| Bronze year partitions 1970 / 2023 / 2024 / 2025 / 2026    | 85 / 360 / 483,572 / 503,361 / 361      |
| Silver unified_txns / products / stores / quality_audit    | 981,011 / 600 / 60 / 8                  |
| Guest lines (retained) / unmatched StockCode lines         | 194,646 / 5,922                         |
| Naive returns join (fan-out)                               | 984,868 (+3,857)                        |
| Returns at line grain / matched / orphan                   | 69,760 / 69,540 / 220                   |
| Gold retail_analytics / store_performance / category_trends | 981,011 / 1,440 / 1,260                |
| `at_reorder_point` TRUE / FALSE / NULL (lines)             | 59,827 / 862,327 / 58,857               |
| `is_return` / `fully_returned` / `has_partial_return` (lines) | 69,540 / 51,427 / 18,113             |
| SKUs at/below reorder point (Q8 lists the slowest 20)      | 46                                      |
| Total net revenue                                          | $31,069,016.81                          |

### Headline findings

| Query  | Finding                                                                                                   |
| ------ | --------------------------------------------------------------------------------------------------------- |
| Q1     | In-Store 53.6% · Online 33.9% · Mobile App 12.5% of net revenue                                           |
| Q2/Q9  | 2025 revenue +3.6% vs 2024; only Aug (−4.2%) and Dec (−3.2%) declined                                     |
| Q3     | In-Store trades 08:00–21:59 and peaks at 13:00; Online / Mobile App peak in the evening (21:00 / 22:00)   |
| Q4     | Electronics Accessories is #1 ($4.28M) at ~$37/unit: high-ticket, not high-volume                         |
| Q5     | Northeast Standard is the largest region × store-type cell ($6.18M)                                       |
| Q6     | Apparel & Accessories via Online returns 24.9% of lines; Food & Snacks In-Store 1.0%                      |
| Q7     | Gifts & Seasonal, week of 2024-12-16: $189.2K = 3.6× the prior 4-week avg, 7.2× an average week; no repeat in 2025 |
| Q8     | 46 SKUs at/below reorder point; among the 20 slowest sellers, Health & Wellness and Home Décor lead (5 each) |
