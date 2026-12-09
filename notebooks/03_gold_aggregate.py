# Databricks notebook source
from pyspark.sql import functions as F
from pyspark.sql.window import Window

SILVER = "workspace.retail_silver"
GOLD   = "workspace.retail_gold"
# InvoiceDate 以 UTC 存储、代表本地购物时间；固定会话时区，避免 year/month/hour 被平移
spark.conf.set("spark.sql.session.timeZone", "UTC")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {GOLD}")

unified  = spark.table(f"{SILVER}.unified_txns")
products = spark.table(f"{SILVER}.products").drop("LastUpdated")
stores   = spark.table(f"{SILVER}.stores").drop("LastUpdated")

def write_gold(df, name):
    (df.write.format("delta").mode("overwrite")
       .option("overwriteSchema", "true")
       .saveAsTable(f"{GOLD}.{name}"))

# COMMAND ----------

ra = (unified
    .join(products, "StockCode", "left")
    .join(stores, "StoreID", "left")
    # 时间字段
    .withColumn("invoice_date", F.to_date("InvoiceDate"))
    .withColumn("invoice_year", F.year("InvoiceDate"))
    .withColumn("invoice_month", F.month("InvoiceDate"))
    .withColumn("invoice_month_name", F.date_format("InvoiceDate", "MMMM"))
    .withColumn("invoice_dayofweek", F.expr("weekday(InvoiceDate) + 1"))
    .withColumn("invoice_hour", F.hour("InvoiceDate"))
    .withColumn("day_type",
        F.when(F.col("invoice_dayofweek") >= 6, "Weekend").otherwise("Weekday"))
    # 金额字段
    .withColumn("revenue", F.round(F.col("net_quantity") * F.col("UnitPrice"), 2))
    .withColumn("gross_revenue", F.round(F.col("Quantity") * F.col("UnitPrice"), 2))
    # 标记字段
    .withColumn("has_partial_return",
        F.col("is_return") & (F.col("returned_quantity") < F.col("Quantity")))
    .withColumn("fully_returned",
        F.col("is_return") & (F.col("returned_quantity") == F.col("Quantity")))
    .withColumn("at_reorder_point", F.col("StockOnHand") <= F.col("ReorderPoint")))

assert ra.count() == unified.count(), "dimension join changed row count"
write_gold(ra, "retail_analytics")

# COMMAND ----------

ra = spark.table(f"{GOLD}.retail_analytics")

store_month = (ra
    .groupBy("StoreID", "StoreName", "Region", "StoreType", "invoice_year", "invoice_month")
    .agg(F.round(F.sum("revenue"), 2).alias("monthly_revenue"),
         F.round(F.avg(F.col("is_return").cast("int")), 4).alias("return_rate")))

regional_median = (store_month
    .groupBy("Region", "invoice_year", "invoice_month")
    .agg(F.round(F.median("monthly_revenue"), 2).alias("regional_median_revenue")))

store_perf = (store_month
    .join(regional_median, ["Region", "invoice_year", "invoice_month"], "left")
    .withColumn("vs_regional_median_pct",
        F.round((F.col("monthly_revenue") - F.col("regional_median_revenue"))
                / F.col("regional_median_revenue") * 100, 2))
    .select("StoreID", "StoreName", "Region", "StoreType", "invoice_year", "invoice_month",
            "monthly_revenue", "return_rate", "regional_median_revenue", "vs_regional_median_pct"))

write_gold(store_perf, "store_performance")

# COMMAND ----------

w4 = Window.partitionBy("Category").orderBy("week_start").rowsBetween(-3, 0)

cat_trends = (ra
    .filter(F.col("Category").isNotNull())
    .withColumn("week_start", F.to_date(F.date_trunc("week", "InvoiceDate")))
    .groupBy("Category", "week_start")
    .agg(F.round(F.sum("revenue"), 2).alias("weekly_revenue"),
         F.sum("net_quantity").alias("weekly_units"))
    .withColumn("rolling_4wk_avg_revenue", F.round(F.avg("weekly_revenue").over(w4), 2))
    .withColumn("rolling_4wk_avg_units", F.round(F.avg("weekly_units").over(w4), 2)))

write_gold(cat_trends, "category_trends")

# COMMAND ----------

for t in ["retail_analytics", "store_performance", "category_trends"]:
    print(t, spark.table(f"{GOLD}.{t}").count())

ra = spark.table(f"{GOLD}.retail_analytics")

display(ra.agg(
    F.round(F.sum("revenue"), 2).alias("revenue"),
    F.round(F.sum("gross_revenue"), 2).alias("gross_revenue"),
    F.sum(F.col("fully_returned").cast("int")).alias("fully_returned"),
    F.sum(F.col("has_partial_return").cast("int")).alias("partial_return"),
    F.sum((F.col("day_type") == "Weekend").cast("int")).alias("weekend_rows")))

display(ra.groupBy("at_reorder_point").count())

print("2024-01-01 dayofweek:",
      ra.filter("invoice_date = '2024-01-01'").select("invoice_dayofweek").distinct().collect())

display(ra.select("InvoiceDate", "invoice_date", "invoice_year", "invoice_month",
                  "invoice_month_name", "invoice_dayofweek", "invoice_hour", "day_type",
                  "revenue", "gross_revenue", "is_return", "has_partial_return",
                  "fully_returned", "at_reorder_point").limit(10))

display(spark.table(f"{GOLD}.category_trends")
        .filter("Category = 'Gifts & Seasonal'")
        .orderBy(F.desc("weekly_revenue")).limit(3))