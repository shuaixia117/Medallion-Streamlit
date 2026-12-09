# Pipeline results

Row counts, schemas and samples for each layer. Each section shows the Databricks screenshot, then the
same evidence as a table from running `notebooks/01`–`03` on the source `final_project_retail` data
with `local/run_pipeline.py` (PySpark 4.0.1 + Delta 4.0.0, session time zone UTC). The values are
identical. Some sections add extra checks: partitions per year, rows per source file, the naive-join
fan-out, and the `at_reorder_point` / day-of-week checks.

The screenshots were taken from an earlier Databricks version of the notebooks, which laid out some
cells differently. For example, `silver_quality_audit.png` shows the five transaction rules, while the table below is the
8-step `retail_silver.quality_audit` that `02_silver_transform.py` writes.

## bronze_row_counts

![bronze_row_counts](bronze_row_counts.png)

Row count of each Bronze table vs. the row count of its source files.

| table | row_count | expected | match |
|---|---|---|---|
| transactions | 987,739 | 987,739 | true |
| products | 624 | 624 | true |
| stores | 63 | 63 | true |
| returns | 73,617 | 73,617 | true |

Rows per `year` partition (out-of-range years are kept in Bronze and dropped in Silver):

| year | rows |
|---|---|
| 1970 | 85 |
| 2023 | 360 |
| 2024 | 483,572 |
| 2025 | 503,361 |
| 2026 | 361 |

Rows per source file (`_source_file`):

| source_file | rows |
|---|---|
| transactions_2024_Q1.parquet | 101,227 |
| transactions_2024_Q2.parquet | 116,185 |
| transactions_2024_Q3.parquet | 116,384 |
| transactions_2024_Q4.parquet | 150,166 |
| transactions_2025_Q1.parquet | 108,205 |
| transactions_2025_Q2.parquet | 120,558 |
| transactions_2025_Q3.parquet | 118,681 |
| transactions_2025_Q4.parquet | 156,333 |

One `_batch_id` per run, shared by all four tables:

| table | batch_ids |
|---|---|
| transactions | 1 |
| products | 1 |
| stores | 1 |
| returns | 1 |

## bronze_schema

![bronze_schema](bronze_schema.png)

`retail_bronze.transactions` (source columns + 3 metadata columns + 2 partition columns):

| column | type | metadata |
|---|---|---|
| InvoiceNo | string |  |
| StockCode | string |  |
| Quantity | int |  |
| InvoiceDate | timestamp |  |
| UnitPrice | double |  |
| CustomerID | string |  |
| StoreID | string |  |
| Channel | string |  |
| _ingest_timestamp | timestamp | ✓ |
| _source_file | string | ✓ |
| _batch_id | string | ✓ |
| year | int |  |
| month | int |  |

## silver_quality_audit

![silver_quality_audit](silver_quality_audit.png)

`retail_silver.quality_audit`, as written by `02_silver_transform.py`. Steps 1–4 and 7 apply to transactions; 5, 6 and 8 cover the dimensions and returns.

| step | rows_before | rows_after | rows_affected | action |
|---|---|---|---|---|
| 1. Quantity <= 0 | 987,739 | 984,282 | 3,457 | drop |
| 2. UnitPrice <= 0 | 984,282 | 981,813 | 2,469 | drop |
| 3. InvoiceDate outside 2024-2025 | 981,813 | 981,011 | 802 | drop |
| 4. NULL CustomerID | 981,011 | 981,011 | 194,646 | retain, flag is_guest |
| 5. products duplicate rows | 624 | 600 | 24 | keep latest LastUpdated |
| 6. stores duplicate rows | 63 | 60 | 3 | keep latest LastUpdated |
| 7. StockCode no product match | 981,011 | 981,011 | 5,922 | retain, product cols NULL in Gold |
| 8. orphan returns | 69,760 | 69,540 | 220 | excluded by left join |

Return events per sales line, and the fan-out the aggregation prevents:

| return_events | lines |
|---|---|
| 1 | 66,306 |
| 2 | 3,051 |
| 3 | 403 |

| approach | rows |
|---|---|
| naive join (raw return events) | 984,868 |
| aggregate first, then join | 981,011 |
| phantom rows prevented | 3,857 |

Silver row counts:

| table | row_count |
|---|---|
| unified_txns | 981,011 |
| products | 600 |
| stores | 60 |
| quality_audit | 8 |

## silver_net_qty_sample

![silver_net_qty_sample](silver_net_qty_sample.png)

Lines returned in more than one event: `net_qty = gross_qty − returned_qty`.

| InvoiceNo | StockCode | gross_qty | returned_qty | net_qty | return_events |
|---|---|---|---|---|---|
| INV1000026 | 11352 | 2 | 2 | 0 | 2 |
| INV1000062 | 22333A | 3 | 3 | 0 | 3 |
| INV1000196 | 14619C | 3 | 2 | 1 | 2 |
| INV1000235 | 15611A | 3 | 3 | 0 | 2 |
| INV1000261 | 21620 | 2 | 2 | 0 | 2 |

## gold_schema

![gold_schema](gold_schema.png)

`retail_gold.retail_analytics` (✓ = one of the 13 derived columns):

| column | type | derived |
|---|---|---|
| StoreID | string |  |
| StockCode | string |  |
| InvoiceNo | string |  |
| Quantity | int |  |
| InvoiceDate | timestamp |  |
| UnitPrice | double |  |
| CustomerID | string |  |
| Channel | string |  |
| is_guest | boolean |  |
| return_events | bigint |  |
| returned_quantity | bigint |  |
| net_quantity | bigint |  |
| is_return | boolean | ✓ |
| Description | string |  |
| Category | string |  |
| UnitCost | double |  |
| ListPrice | double |  |
| ReorderPoint | int |  |
| StockOnHand | int |  |
| IsActive | boolean |  |
| StoreName | string |  |
| City | string |  |
| State | string |  |
| Region | string |  |
| StoreType | string |  |
| SquareFeet | bigint |  |
| OpenDate | date |  |
| invoice_date | date | ✓ |
| invoice_year | int | ✓ |
| invoice_month | int | ✓ |
| invoice_month_name | string | ✓ |
| invoice_dayofweek | int | ✓ |
| invoice_hour | int | ✓ |
| day_type | string | ✓ |
| revenue | double | ✓ |
| gross_revenue | double | ✓ |
| has_partial_return | boolean | ✓ |
| fully_returned | boolean | ✓ |
| at_reorder_point | boolean | ✓ |

## gold_row_counts

![gold_row_counts](gold_row_counts.png)

| table | row_count |
|---|---|
| retail_analytics | 981,011 |
| store_performance | 1,440 |
| category_trends | 1,260 |

## gold_sample

![gold_sample](gold_sample.png)

10 rows of `retail_gold.retail_analytics` with the derived columns (returned lines first, so the flags vary):

| InvoiceNo | StockCode | Quantity | returned_quantity | net_quantity | UnitPrice | invoice_date | invoice_year | invoice_month | invoice_month_name | invoice_dayofweek | invoice_hour | day_type | revenue | gross_revenue | is_return | has_partial_return | fully_returned | at_reorder_point |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| INV1000000 | 11897A | 1 | 1 | 0 | 74.95 | 2024-01-01 | 2024 | 1 | January | 1 | 0 | Weekday | 0 | 74.95 | true | false | true | false |
| INV1000000 | 18181 | 1 | 1 | 0 | 23.99 | 2024-01-01 | 2024 | 1 | January | 1 | 0 | Weekday | 0 | 23.99 | true | false | true | false |
| INV1000002 | 18925B | 5 | 4 | 1 | 5.25 | 2024-01-01 | 2024 | 1 | January | 1 | 1 | Weekday | 5.25 | 26.25 | true | true | false | false |
| INV1000007 | 17413C | 1 | 1 | 0 | 59.49 | 2024-01-01 | 2024 | 1 | January | 1 | 7 | Weekday | 0 | 59.49 | true | false | true | false |
| INV1000010 | 10736 | 2 | 1 | 1 | 11.72 | 2024-01-01 | 2024 | 1 | January | 1 | 8 | Weekday | 11.72 | 23.44 | true | true | false | false |
| INV1000019 | 19340C | 1 | 1 | 0 | 12.99 | 2024-01-01 | 2024 | 1 | January | 1 | 10 | Weekday | 0 | 12.99 | true | false | true | false |
| INV1000022 | 17832 | 1 | 1 | 0 | 21.95 | 2024-01-01 | 2024 | 1 | January | 1 | 10 | Weekday | 0 | 21.95 | true | false | true | false |
| INV1000022 | 21564 | 2 | 1 | 1 | 7.25 | 2024-01-01 | 2024 | 1 | January | 1 | 10 | Weekday | 7.25 | 14.5 | true | true | false | NULL |
| INV1000026 | 11352 | 2 | 2 | 0 | 8.49 | 2024-01-01 | 2024 | 1 | January | 1 | 10 | Weekday | 0 | 16.98 | true | false | true | false |
| INV1000035 | 18454 | 1 | 1 | 0 | 19.49 | 2024-01-01 | 2024 | 1 | January | 1 | 11 | Weekday | 0 | 19.49 | true | false | true | false |

Derived-column checks:

| revenue | gross_revenue | is_return | fully_returned | has_partial_return | weekend_lines |
|---|---|---|---|---|---|
| 31,069,016.81 | 33,354,062.36 | 69,540 | 51,427 | 18,113 | 334,977 |

| at_reorder_point | lines |
|---|---|
| NULL | 58,857 |
| false | 862,327 |
| true | 59,827 |

| invoice_date | weekday | invoice_dayofweek | day_type |
|---|---|---|---|
| 2024-01-01 | Monday | 1 | Weekday |
| 2024-01-06 | Saturday | 6 | Weekend |
| 2024-01-07 | Sunday | 7 | Weekend |
