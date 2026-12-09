# Query results Q1–Q9

The nine analysis queries from `notebooks/04_query.py`.
For each query: the Databricks screenshot, the SQL, and the full output from the same local run as
[`../pipeline/pipeline_results.md`](../pipeline/pipeline_results.md). The values are identical.

## Q1 · Channel Revenue Share

![q1_channel_revenue](q1_channel_revenue.png)

```sql
SELECT Channel, COUNT(*) AS lines, SUM(net_quantity) AS units,
       ROUND(SUM(revenue), 2) AS revenue,
       ROUND(SUM(revenue) / SUM(SUM(revenue)) OVER () * 100, 1) AS pct
FROM retail_gold.retail_analytics
GROUP BY Channel
ORDER BY revenue DESC
```

| Channel | lines | units | revenue | pct |
|---|---|---|---|---|
| In-Store | 515,195 | 1,024,795 | 16,656,528.01 | 53.6 |
| Online | 340,889 | 653,651 | 10,531,255.11 | 33.9 |
| Mobile App | 124,927 | 239,912 | 3,881,233.69 | 12.5 |

## Q2 · Monthly Revenue by Year

![q2_monthly_trend](q2_monthly_trend.png)

```sql
SELECT invoice_year, invoice_month, invoice_month_name,
       ROUND(SUM(revenue), 2) AS monthly_revenue
FROM retail_gold.retail_analytics
GROUP BY 1, 2, 3
ORDER BY 1, 2
```

| invoice_year | invoice_month | invoice_month_name | monthly_revenue |
|---|---|---|---|
| 2024 | 1 | January | 955,923.67 |
| 2024 | 2 | February | 954,357.37 |
| 2024 | 3 | March | 1,258,757.53 |
| 2024 | 4 | April | 1,193,819.44 |
| 2024 | 5 | May | 1,310,687.07 |
| 2024 | 6 | June | 1,251,698.96 |
| 2024 | 7 | July | 1,212,725.60 |
| 2024 | 8 | August | 1,323,632.12 |
| 2024 | 9 | September | 1,183,631.64 |
| 2024 | 10 | October | 1,298,255.17 |
| 2024 | 11 | November | 1,495,745.87 |
| 2024 | 12 | December | 1,817,802.41 |
| 2025 | 1 | January | 1,062,645.66 |
| 2025 | 2 | February | 1,020,076.77 |
| 2025 | 3 | March | 1,298,868.33 |
| 2025 | 4 | April | 1,234,658.89 |
| 2025 | 5 | May | 1,389,592.30 |
| 2025 | 6 | June | 1,274,887.99 |
| 2025 | 7 | July | 1,263,006.31 |
| 2025 | 8 | August | 1,268,165.29 |
| 2025 | 9 | September | 1,215,707.25 |
| 2025 | 10 | October | 1,390,029.95 |
| 2025 | 11 | November | 1,633,845.00 |
| 2025 | 12 | December | 1,760,496.22 |

## Q3 · Revenue by Hour & Channel

![q3_hourly_demand](q3_hourly_demand.png)

```sql
SELECT invoice_hour, Channel, COUNT(*) AS transactions,
       ROUND(SUM(revenue), 2) AS revenue
FROM retail_gold.retail_analytics
GROUP BY 1, 2
ORDER BY 1, 2
```

| invoice_hour | Channel | transactions | revenue |
|---|---|---|---|
| 0 | Mobile App | 1,615 | 48,418.84 |
| 0 | Online | 6,734 | 207,506.39 |
| 1 | Mobile App | 469 | 13,565.59 |
| 1 | Online | 6,499 | 196,938.12 |
| 2 | Mobile App | 510 | 15,594.97 |
| 2 | Online | 1,816 | 57,367.20 |
| 3 | Mobile App | 464 | 14,391.58 |
| 3 | Online | 2,043 | 60,170.66 |
| 4 | Mobile App | 502 | 15,200.16 |
| 4 | Online | 2,030 | 62,606.74 |
| 5 | Mobile App | 643 | 21,525.92 |
| 5 | Online | 1,835 | 56,374.74 |
| 6 | Mobile App | 3,694 | 114,810.59 |
| 6 | Online | 2,032 | 60,681.36 |
| 7 | Mobile App | 7,065 | 220,036.73 |
| 7 | Online | 6,637 | 203,070.89 |
| 8 | In-Store | 11,868 | 385,049.91 |
| 8 | Mobile App | 9,642 | 298,908.24 |
| 8 | Online | 7,860 | 241,406.96 |
| 9 | In-Store | 15,062 | 484,914.25 |
| 9 | Mobile App | 6,935 | 216,731.79 |
| 9 | Online | 9,332 | 283,312.60 |
| 10 | In-Store | 23,969 | 769,398.11 |
| 10 | Mobile App | 3,767 | 117,840.97 |
| 10 | Online | 13,057 | 408,504.90 |
| 11 | In-Store | 39,988 | 1,278,472.90 |
| 11 | Mobile App | 4,853 | 146,924.89 |
| 11 | Online | 17,392 | 536,051.89 |
| 12 | In-Store | 54,166 | 1,750,435.05 |
| 12 | Mobile App | 10,083 | 310,657.50 |
| 12 | Online | 19,302 | 597,560.81 |
| 13 | In-Store | 56,214 | 1,808,545.35 |
| 13 | Mobile App | 9,656 | 306,957.80 |
| 13 | Online | 19,787 | 598,924.73 |
| 14 | In-Store | 45,298 | 1,468,004.71 |
| 14 | Mobile App | 4,712 | 145,048.02 |
| 14 | Online | 17,420 | 546,249.31 |
| 15 | In-Store | 39,598 | 1,267,194.94 |
| 15 | Mobile App | 1,922 | 63,472.34 |
| 15 | Online | 14,008 | 430,867.12 |
| 16 | In-Store | 43,953 | 1,426,151.54 |
| 16 | Mobile App | 1,480 | 41,822.02 |
| 16 | Online | 13,258 | 416,355.50 |
| 17 | In-Store | 50,321 | 1,636,829.12 |
| 17 | Mobile App | 1,777 | 54,031.22 |
| 17 | Online | 15,547 | 474,718.99 |
| 18 | In-Store | 51,094 | 1,661,511.70 |
| 18 | Mobile App | 2,371 | 73,709.06 |
| 18 | Online | 20,753 | 621,690.36 |
| 19 | In-Store | 39,355 | 1,287,671.48 |
| 19 | Mobile App | 4,849 | 155,017.35 |
| 19 | Online | 28,772 | 898,386.06 |
| 20 | In-Store | 26,937 | 877,056.34 |
| 20 | Mobile App | 9,917 | 300,390.58 |
| 20 | Online | 33,199 | 1,024,001.62 |
| 21 | In-Store | 17,372 | 555,292.61 |
| 21 | Mobile App | 14,178 | 439,366.39 |
| 21 | Online | 33,007 | 1,030,595.84 |
| 22 | Mobile App | 14,147 | 445,391.05 |
| 22 | Online | 27,288 | 849,207.35 |
| 23 | Mobile App | 9,676 | 301,420.09 |
| 23 | Online | 21,281 | 668,704.97 |

## Q4 · Top 10 Categories

![q4_top_categories](q4_top_categories.png)

```sql
SELECT Category, ROUND(SUM(revenue), 2) AS revenue, SUM(net_quantity) AS units
FROM retail_gold.retail_analytics
WHERE Category IS NOT NULL
GROUP BY 1
ORDER BY revenue DESC
LIMIT 10
```

| Category | revenue | units |
|---|---|---|
| Electronics Accessories | 4,278,021.23 | 116,609 |
| Apparel & Accessories | 3,572,790.48 | 139,269 |
| Kitchen & Dining | 3,351,208.71 | 230,199 |
| Garden & Outdoor | 3,203,886.62 | 98,713 |
| Gifts & Seasonal | 2,752,693.15 | 194,738 |
| Toys & Games | 2,483,824.47 | 152,651 |
| Home Décor | 2,479,486.06 | 188,167 |
| Pet Supplies | 2,139,354.96 | 110,700 |
| Personal Care | 2,054,274.43 | 161,336 |
| Food & Snacks | 1,687,135.58 | 215,286 |

## Q5 · Revenue by Region & StoreType

![q5_store_performance](q5_store_performance.png)

```sql
SELECT Region, StoreType, ROUND(SUM(monthly_revenue), 2) AS revenue
FROM retail_gold.store_performance
GROUP BY 1, 2
ORDER BY 1, 2
```

| Region | StoreType | revenue |
|---|---|---|
| Midwest | Express | 193,334.02 |
| Midwest | Flagship | 1,218,660.88 |
| Midwest | Outlet | 1,499,317.87 |
| Midwest | Standard | 2,293,272.81 |
| Northeast | Express | 238,507.78 |
| Northeast | Flagship | 1,226,986.48 |
| Northeast | Outlet | 485,138.75 |
| Northeast | Standard | 6,184,256.38 |
| Southeast | Express | 413,247.93 |
| Southeast | Flagship | 2,142,947.71 |
| Southeast | Outlet | 1,064,329.13 |
| Southeast | Standard | 3,082,780.96 |
| Southwest | Express | 385,179.02 |
| Southwest | Flagship | 1,811,264.06 |
| Southwest | Outlet | 751,140.26 |
| Southwest | Standard | 1,796,251.12 |
| West | Express | 494,167.57 |
| West | Flagship | 980,541.06 |
| West | Outlet | 1,354,537.06 |
| West | Standard | 3,453,155.96 |

## Q6 · Return Rate by Category & Channel

![q6_return_rates](q6_return_rates.png)

```sql
SELECT Category, Channel,
       ROUND(SUM(CAST(is_return AS INT)) / COUNT(*), 4) AS return_rate
FROM retail_gold.retail_analytics
WHERE Category IS NOT NULL
GROUP BY 1, 2
ORDER BY return_rate DESC
```

| Category | Channel | return_rate |
|---|---|---|
| Apparel & Accessories | Online | 0.2489 |
| Apparel & Accessories | Mobile App | 0.2118 |
| Electronics Accessories | Online | 0.1757 |
| Electronics Accessories | Mobile App | 0.1499 |
| Apparel & Accessories | In-Store | 0.1183 |
| Home Décor | Online | 0.1171 |
| Toys & Games | Online | 0.1016 |
| Home Décor | Mobile App | 0.1012 |
| Kitchen & Dining | Online | 0.0887 |
| Electronics Accessories | In-Store | 0.0857 |
| Garden & Outdoor | Online | 0.0856 |
| Toys & Games | Mobile App | 0.0837 |
| Garden & Outdoor | Mobile App | 0.0813 |
| Kitchen & Dining | Mobile App | 0.0734 |
| Gifts & Seasonal | Online | 0.073 |
| Health & Wellness | Online | 0.0726 |
| Health & Wellness | Mobile App | 0.0666 |
| Personal Care | Online | 0.06 |
| Gifts & Seasonal | Mobile App | 0.0596 |
| Pet Supplies | Online | 0.0592 |
| Home Décor | In-Store | 0.0543 |
| Pet Supplies | Mobile App | 0.0499 |
| Toys & Games | In-Store | 0.0489 |
| Personal Care | Mobile App | 0.0488 |
| Stationery & Office | Online | 0.0434 |
| Kitchen & Dining | In-Store | 0.0425 |
| Garden & Outdoor | In-Store | 0.0404 |
| Stationery & Office | Mobile App | 0.0378 |
| Gifts & Seasonal | In-Store | 0.0349 |
| Health & Wellness | In-Store | 0.0337 |
| Personal Care | In-Store | 0.0305 |
| Pet Supplies | In-Store | 0.0279 |
| Food & Snacks | Online | 0.0218 |
| Stationery & Office | In-Store | 0.02 |
| Food & Snacks | Mobile App | 0.0179 |
| Food & Snacks | In-Store | 0.01 |

## Q7 · Weekly Revenue — Anomaly

![q7_anomaly_weekly](q7_anomaly_weekly.png)

```sql
SELECT DATE_TRUNC('week', week_start) AS wk, Category,
       ROUND(SUM(weekly_revenue), 2) AS revenue
FROM retail_gold.category_trends
WHERE Category = 'Gifts & Seasonal'
GROUP BY 1, 2
ORDER BY 1
```

| wk | Category | revenue |
|---|---|---|
| 2024-01-01 00:00:00 | Gifts & Seasonal | 11,679.42 |
| 2024-01-08 00:00:00 | Gifts & Seasonal | 9,733.86 |
| 2024-01-15 00:00:00 | Gifts & Seasonal | 11,445.41 |
| 2024-01-22 00:00:00 | Gifts & Seasonal | 12,145.29 |
| 2024-01-29 00:00:00 | Gifts & Seasonal | 17,059.82 |
| 2024-02-05 00:00:00 | Gifts & Seasonal | 18,007.06 |
| 2024-02-12 00:00:00 | Gifts & Seasonal | 19,182.46 |
| 2024-02-19 00:00:00 | Gifts & Seasonal | 18,263.51 |
| 2024-02-26 00:00:00 | Gifts & Seasonal | 19,874.40 |
| 2024-03-04 00:00:00 | Gifts & Seasonal | 19,299.38 |
| 2024-03-11 00:00:00 | Gifts & Seasonal | 20,660.11 |
| 2024-03-18 00:00:00 | Gifts & Seasonal | 21,521.60 |
| 2024-03-25 00:00:00 | Gifts & Seasonal | 19,842.14 |
| 2024-04-01 00:00:00 | Gifts & Seasonal | 19,309.72 |
| 2024-04-08 00:00:00 | Gifts & Seasonal | 18,116.24 |
| 2024-04-15 00:00:00 | Gifts & Seasonal | 19,535.33 |
| 2024-04-22 00:00:00 | Gifts & Seasonal | 17,920.94 |
| 2024-04-29 00:00:00 | Gifts & Seasonal | 20,857.40 |
| 2024-05-06 00:00:00 | Gifts & Seasonal | 21,373.88 |
| 2024-05-13 00:00:00 | Gifts & Seasonal | 20,850.97 |
| 2024-05-20 00:00:00 | Gifts & Seasonal | 22,833.56 |
| 2024-05-27 00:00:00 | Gifts & Seasonal | 22,112.99 |
| 2024-06-03 00:00:00 | Gifts & Seasonal | 19,644.49 |
| 2024-06-10 00:00:00 | Gifts & Seasonal | 20,104.14 |
| 2024-06-17 00:00:00 | Gifts & Seasonal | 19,163.55 |
| 2024-06-24 00:00:00 | Gifts & Seasonal | 18,920.30 |
| 2024-07-01 00:00:00 | Gifts & Seasonal | 18,779.73 |
| 2024-07-08 00:00:00 | Gifts & Seasonal | 20,281.70 |
| 2024-07-15 00:00:00 | Gifts & Seasonal | 18,095.44 |
| 2024-07-22 00:00:00 | Gifts & Seasonal | 20,655.69 |
| 2024-07-29 00:00:00 | Gifts & Seasonal | 21,277.88 |
| 2024-08-05 00:00:00 | Gifts & Seasonal | 21,141.77 |
| 2024-08-12 00:00:00 | Gifts & Seasonal | 18,483.40 |
| 2024-08-19 00:00:00 | Gifts & Seasonal | 19,600.55 |
| 2024-08-26 00:00:00 | Gifts & Seasonal | 21,802.72 |
| 2024-09-02 00:00:00 | Gifts & Seasonal | 18,796.29 |
| 2024-09-09 00:00:00 | Gifts & Seasonal | 19,207.04 |
| 2024-09-16 00:00:00 | Gifts & Seasonal | 17,972.56 |
| 2024-09-23 00:00:00 | Gifts & Seasonal | 19,702.52 |
| 2024-09-30 00:00:00 | Gifts & Seasonal | 27,510.40 |
| 2024-10-07 00:00:00 | Gifts & Seasonal | 25,844.65 |
| 2024-10-14 00:00:00 | Gifts & Seasonal | 26,014.96 |
| 2024-10-21 00:00:00 | Gifts & Seasonal | 28,511.90 |
| 2024-10-28 00:00:00 | Gifts & Seasonal | 33,967.23 |
| 2024-11-04 00:00:00 | Gifts & Seasonal | 36,403.57 |
| 2024-11-11 00:00:00 | Gifts & Seasonal | 40,443.91 |
| 2024-11-18 00:00:00 | Gifts & Seasonal | 41,267.52 |
| 2024-11-25 00:00:00 | Gifts & Seasonal | 51,402.93 |
| 2024-12-02 00:00:00 | Gifts & Seasonal | 58,474.80 |
| 2024-12-09 00:00:00 | Gifts & Seasonal | 56,366.71 |
| 2024-12-16 00:00:00 | Gifts & Seasonal | 189,234.39 |
| 2024-12-23 00:00:00 | Gifts & Seasonal | 54,170.49 |
| 2024-12-30 00:00:00 | Gifts & Seasonal | 21,922.66 |
| 2025-01-06 00:00:00 | Gifts & Seasonal | 10,283.74 |
| 2025-01-13 00:00:00 | Gifts & Seasonal | 10,660.75 |
| 2025-01-20 00:00:00 | Gifts & Seasonal | 12,176.61 |
| 2025-01-27 00:00:00 | Gifts & Seasonal | 14,595.24 |
| 2025-02-03 00:00:00 | Gifts & Seasonal | 19,829.90 |
| 2025-02-10 00:00:00 | Gifts & Seasonal | 19,172.16 |
| 2025-02-17 00:00:00 | Gifts & Seasonal | 23,884.83 |
| 2025-02-24 00:00:00 | Gifts & Seasonal | 20,398.47 |
| 2025-03-03 00:00:00 | Gifts & Seasonal | 19,323.08 |
| 2025-03-10 00:00:00 | Gifts & Seasonal | 21,099.48 |
| 2025-03-17 00:00:00 | Gifts & Seasonal | 22,778.90 |
| 2025-03-24 00:00:00 | Gifts & Seasonal | 21,471.39 |
| 2025-03-31 00:00:00 | Gifts & Seasonal | 19,569.48 |
| 2025-04-07 00:00:00 | Gifts & Seasonal | 19,539.88 |
| 2025-04-14 00:00:00 | Gifts & Seasonal | 18,713.25 |
| 2025-04-21 00:00:00 | Gifts & Seasonal | 19,132.51 |
| 2025-04-28 00:00:00 | Gifts & Seasonal | 21,100.01 |
| 2025-05-05 00:00:00 | Gifts & Seasonal | 20,159.37 |
| 2025-05-12 00:00:00 | Gifts & Seasonal | 23,286.28 |
| 2025-05-19 00:00:00 | Gifts & Seasonal | 21,104.57 |
| 2025-05-26 00:00:00 | Gifts & Seasonal | 20,991.15 |
| 2025-06-02 00:00:00 | Gifts & Seasonal | 21,012.18 |
| 2025-06-09 00:00:00 | Gifts & Seasonal | 18,440.48 |
| 2025-06-16 00:00:00 | Gifts & Seasonal | 20,199.20 |
| 2025-06-23 00:00:00 | Gifts & Seasonal | 18,366.78 |
| 2025-06-30 00:00:00 | Gifts & Seasonal | 22,008.46 |
| 2025-07-07 00:00:00 | Gifts & Seasonal | 22,164.32 |
| 2025-07-14 00:00:00 | Gifts & Seasonal | 24,305.10 |
| 2025-07-21 00:00:00 | Gifts & Seasonal | 20,432.30 |
| 2025-07-28 00:00:00 | Gifts & Seasonal | 19,935.29 |
| 2025-08-04 00:00:00 | Gifts & Seasonal | 18,254.12 |
| 2025-08-11 00:00:00 | Gifts & Seasonal | 17,800.33 |
| 2025-08-18 00:00:00 | Gifts & Seasonal | 19,306.43 |
| 2025-08-25 00:00:00 | Gifts & Seasonal | 20,094.11 |
| 2025-09-01 00:00:00 | Gifts & Seasonal | 22,270.28 |
| 2025-09-08 00:00:00 | Gifts & Seasonal | 22,453.97 |
| 2025-09-15 00:00:00 | Gifts & Seasonal | 22,048.81 |
| 2025-09-22 00:00:00 | Gifts & Seasonal | 20,912.75 |
| 2025-09-29 00:00:00 | Gifts & Seasonal | 26,348.04 |
| 2025-10-06 00:00:00 | Gifts & Seasonal | 27,680.28 |
| 2025-10-13 00:00:00 | Gifts & Seasonal | 27,982.63 |
| 2025-10-20 00:00:00 | Gifts & Seasonal | 28,277.92 |
| 2025-10-27 00:00:00 | Gifts & Seasonal | 37,836.11 |
| 2025-11-03 00:00:00 | Gifts & Seasonal | 42,940.78 |
| 2025-11-10 00:00:00 | Gifts & Seasonal | 40,687.76 |
| 2025-11-17 00:00:00 | Gifts & Seasonal | 39,503.58 |
| 2025-11-24 00:00:00 | Gifts & Seasonal | 52,180.57 |
| 2025-12-01 00:00:00 | Gifts & Seasonal | 60,864.62 |
| 2025-12-08 00:00:00 | Gifts & Seasonal | 54,165.12 |
| 2025-12-15 00:00:00 | Gifts & Seasonal | 56,499.54 |
| 2025-12-22 00:00:00 | Gifts & Seasonal | 59,036.83 |
| 2025-12-29 00:00:00 | Gifts & Seasonal | 22,622.03 |

## Q8 · SKUs at Reorder Point

![q8_reorder_alerts](q8_reorder_alerts.png)

```sql
SELECT StockCode, Description, Category, ReorderPoint, SUM(net_quantity) AS net_sold
FROM retail_gold.retail_analytics
WHERE at_reorder_point = TRUE
GROUP BY 1, 2, 3, 4
ORDER BY net_sold ASC
LIMIT 20
```

| StockCode | Description | Category | ReorderPoint | net_sold |
|---|---|---|---|---|
| 17595 | STAR GOLD GLOVES | Apparel & Accessories | 112 | 565 |
| 21274 | MODERN BLACK RESISTANCE BANDS | Health & Wellness | 64 | 603 |
| 21555C | CLASSIC SILVER RESISTANCE BANDS | Health & Wellness | 93 | 647 |
| 10490 | GEOMETRIC GOLD CUSHION COVER | Home Décor | 135 | 662 |
| 11387C | MODERN GREEN THROW BLANKET | Home Décor | 82 | 681 |
| 19749 | SCANDI GREEN POWER BANK | Electronics Accessories | 81 | 766 |
| 11133 | BOTANICAL GREEN CUSHION COVER | Home Décor | 83 | 766 |
| 20952 | SPOTTY GOLD RESISTANCE BANDS | Health & Wellness | 44 | 791 |
| 11151B | SCANDI SILVER CUSHION COVER | Home Décor | 95 | 813 |
| 17028 | BOTANICAL BLACK BODY WASH | Personal Care | 122 | 856 |
| 11293 | GEOMETRIC RED CANDLE HOLDER | Home Décor | 93 | 877 |
| 21199A | SPOTTY BLUE VITAMIN ORGANISER | Health & Wellness | 63 | 922 |
| 15333A | RETRO GREEN SKIPPING ROPE | Toys & Games | 70 | 926 |
| 15791C | GEOMETRIC SILVER BUILDING BLOCKS | Toys & Games | 131 | 933 |
| 20280 | RUSTIC BLACK LEASH | Pet Supplies | 15 | 969 |
| 21429 | RUSTIC SILVER FOAM ROLLER | Health & Wellness | 71 | 1,088 |
| 13561 | CLASSIC GREEN GIFT BOX | Gifts & Seasonal | 77 | 1,150 |
| 15957 | RUSTIC GOLD CARD GAME | Toys & Games | 32 | 1,232 |
| 19263 | STRIPED IVORY SOLAR LIGHT | Garden & Outdoor | 70 | 1,286 |
| 18325 | HEART RED GLOVES | Apparel & Accessories | 25 | 1,348 |

## Q9 · Year-over-Year Comparison

![q9_yoy_comparison](q9_yoy_comparison.png)

```sql
SELECT a.invoice_month, a.invoice_month_name,
       ROUND(a.r, 2) AS rev_2024, ROUND(b.r, 2) AS rev_2025,
       ROUND((b.r - a.r) / a.r * 100, 1) AS yoy_pct
FROM (SELECT invoice_month, invoice_month_name, SUM(revenue) r
      FROM retail_gold.retail_analytics WHERE invoice_year = 2024 GROUP BY 1, 2) a
JOIN (SELECT invoice_month, SUM(revenue) r
      FROM retail_gold.retail_analytics WHERE invoice_year = 2025 GROUP BY 1) b
  ON a.invoice_month = b.invoice_month
ORDER BY 1
```

| invoice_month | invoice_month_name | rev_2024 | rev_2025 | yoy_pct |
|---|---|---|---|---|
| 1 | January | 955,923.67 | 1,062,645.66 | 11.2 |
| 2 | February | 954,357.37 | 1,020,076.77 | 6.9 |
| 3 | March | 1,258,757.53 | 1,298,868.33 | 3.2 |
| 4 | April | 1,193,819.44 | 1,234,658.89 | 3.4 |
| 5 | May | 1,310,687.07 | 1,389,592.30 | 6 |
| 6 | June | 1,251,698.96 | 1,274,887.99 | 1.9 |
| 7 | July | 1,212,725.60 | 1,263,006.31 | 4.1 |
| 8 | August | 1,323,632.12 | 1,268,165.29 | -4.2 |
| 9 | September | 1,183,631.64 | 1,215,707.25 | 2.7 |
| 10 | October | 1,298,255.17 | 1,390,029.95 | 7.1 |
| 11 | November | 1,495,745.87 | 1,633,845.00 | 9.2 |
| 12 | December | 1,817,802.41 | 1,760,496.22 | -3.2 |
