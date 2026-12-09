# Databricks notebook source
# MAGIC %sql
# MAGIC USE CATALOG workspace;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Q1 Channel Revenue Share
# MAGIC SELECT Channel, COUNT(*) AS lines, SUM(net_quantity) AS units,
# MAGIC        ROUND(SUM(revenue), 2) AS revenue,
# MAGIC        ROUND(SUM(revenue) / SUM(SUM(revenue)) OVER () * 100, 1) AS pct
# MAGIC FROM retail_gold.retail_analytics
# MAGIC GROUP BY Channel
# MAGIC ORDER BY revenue DESC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Q2 Monthly Revenue by Year
# MAGIC SELECT invoice_year, invoice_month, invoice_month_name,
# MAGIC        ROUND(SUM(revenue), 2) AS monthly_revenue
# MAGIC FROM retail_gold.retail_analytics
# MAGIC GROUP BY 1, 2, 3
# MAGIC ORDER BY 1, 2

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Q3 Revenue by Hour & Channel
# MAGIC SELECT invoice_hour, Channel, COUNT(*) AS transactions,
# MAGIC        ROUND(SUM(revenue), 2) AS revenue
# MAGIC FROM retail_gold.retail_analytics
# MAGIC GROUP BY 1, 2
# MAGIC ORDER BY 1, 2

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Q4 Top 10 Categories
# MAGIC SELECT Category, ROUND(SUM(revenue), 2) AS revenue, SUM(net_quantity) AS units
# MAGIC FROM retail_gold.retail_analytics
# MAGIC WHERE Category IS NOT NULL
# MAGIC GROUP BY 1
# MAGIC ORDER BY revenue DESC
# MAGIC LIMIT 10

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Q5 Revenue by Region & StoreType
# MAGIC SELECT Region, StoreType, ROUND(SUM(monthly_revenue), 2) AS revenue
# MAGIC FROM retail_gold.store_performance
# MAGIC GROUP BY 1, 2
# MAGIC ORDER BY 1, 2

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Q6 Return Rate by Category & Channel
# MAGIC SELECT Category, Channel,
# MAGIC        ROUND(SUM(CAST(is_return AS INT)) / COUNT(*), 4) AS return_rate
# MAGIC FROM retail_gold.retail_analytics
# MAGIC WHERE Category IS NOT NULL
# MAGIC GROUP BY 1, 2
# MAGIC ORDER BY return_rate DESC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Q7 Weekly Revenue — Anomaly
# MAGIC SELECT DATE_TRUNC('week', week_start) AS wk, Category,
# MAGIC        ROUND(SUM(weekly_revenue), 2) AS revenue
# MAGIC FROM retail_gold.category_trends
# MAGIC WHERE Category = 'Gifts & Seasonal'
# MAGIC GROUP BY 1, 2
# MAGIC ORDER BY 1

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Q8 SKUs at Reorder Point
# MAGIC SELECT StockCode, Description, Category, ReorderPoint, SUM(net_quantity) AS net_sold
# MAGIC FROM retail_gold.retail_analytics
# MAGIC WHERE at_reorder_point = TRUE
# MAGIC GROUP BY 1, 2, 3, 4
# MAGIC ORDER BY net_sold ASC
# MAGIC LIMIT 20

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Q9 Year-over-Year Comparison
# MAGIC SELECT a.invoice_month, a.invoice_month_name,
# MAGIC        ROUND(a.r, 2) AS rev_2024, ROUND(b.r, 2) AS rev_2025,
# MAGIC        ROUND((b.r - a.r) / a.r * 100, 1) AS yoy_pct
# MAGIC FROM (SELECT invoice_month, invoice_month_name, SUM(revenue) r
# MAGIC       FROM retail_gold.retail_analytics WHERE invoice_year = 2024 GROUP BY 1, 2) a
# MAGIC JOIN (SELECT invoice_month, SUM(revenue) r
# MAGIC       FROM retail_gold.retail_analytics WHERE invoice_year = 2025 GROUP BY 1) b
# MAGIC   ON a.invoice_month = b.invoice_month
# MAGIC ORDER BY 1

# COMMAND ----------

import os

G = "workspace.retail_gold"
EXPORT = "/Volumes/workspace/retail/raw/app_exports"
os.makedirs(EXPORT, exist_ok=True)

exports = {
    # Chart 1、Chart 2、同比分析
    "channel_month": f"""
        SELECT invoice_year, invoice_month, invoice_month_name, Channel,
               COUNT(*) AS lines, SUM(net_quantity) AS units,
               ROUND(SUM(revenue), 2) AS revenue
        FROM {G}.retail_analytics GROUP BY 1, 2, 3, 4""",
    # Chart 3
    "hour_channel": f"""
        SELECT invoice_year, invoice_hour, Channel,
               COUNT(*) AS transactions, ROUND(SUM(revenue), 2) AS revenue
        FROM {G}.retail_analytics GROUP BY 1, 2, 3""",
    # Chart 4、Chart 6
    "category_channel": f"""
        SELECT invoice_year, Channel, Category,
               COUNT(*) AS lines, SUM(CAST(is_return AS INT)) AS return_lines,
               SUM(net_quantity) AS units, ROUND(SUM(revenue), 2) AS revenue
        FROM {G}.retail_analytics WHERE Category IS NOT NULL GROUP BY 1, 2, 3""",
    # Chart 5
    "store_region_type": f"""
        SELECT invoice_year, Region, StoreType,
               ROUND(SUM(monthly_revenue), 2) AS revenue
        FROM {G}.store_performance GROUP BY 1, 2, 3""",
    # Chart 7
    "category_weekly": f"""
        SELECT Category, week_start, weekly_revenue, weekly_units,
               rolling_4wk_avg_revenue
        FROM {G}.category_trends ORDER BY Category, week_start""",
    # 补货预警表
    "reorder_alerts": f"""
        SELECT StockCode, Description, Category, ReorderPoint,
               SUM(net_quantity) AS net_sold
        FROM {G}.retail_analytics WHERE at_reorder_point = TRUE
        GROUP BY 1, 2, 3, 4 ORDER BY net_sold ASC LIMIT 20""",
}

for name, sql in exports.items():
    pdf = spark.sql(sql).toPandas()
    pdf.to_csv(f"{EXPORT}/{name}.csv", index=False)
    print(f"{name}: {len(pdf)} rows")