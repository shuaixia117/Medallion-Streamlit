# Databricks notebook source
from pyspark.sql import functions as F

BRONZE = "workspace.retail_bronze"
SILVER = "workspace.retail_silver"
# InvoiceDate 以 UTC 存储、代表本地购物时间；固定会话时区，避免 year/month/hour 被平移
spark.conf.set("spark.sql.session.timeZone", "UTC")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {SILVER}")

txn_b   = spark.table(f"{BRONZE}.transactions")
prod_b  = spark.table(f"{BRONZE}.products")
store_b = spark.table(f"{BRONZE}.stores")
ret_b   = spark.table(f"{BRONZE}.returns")

# COMMAND ----------

display(txn_b.agg(
    F.count("*").alias("total"),
    F.sum((F.col("Quantity") <= 0).cast("int")).alias("qty_le_0"),
    F.sum((F.col("UnitPrice") <= 0).cast("int")).alias("price_le_0"),
    F.sum((~F.col("year").isin(2024, 2025)).cast("int")).alias("date_out_of_range"),
    F.sum(F.col("CustomerID").isNull().cast("int")).alias("null_customer"),
))

# COMMAND ----------

print("products:", prod_b.count(), "rows,",
      prod_b.select("StockCode").distinct().count(), "distinct StockCode")
print("stores:", store_b.count(), "rows,",
      store_b.select("StoreID").distinct().count(), "distinct StoreID")
print("ReorderPoint NULL:", prod_b.filter("ReorderPoint IS NULL").count())

dup_ids = store_b.groupBy("StoreID").count().filter("count > 1").select("StoreID")
display(store_b.join(dup_ids, "StoreID")
               .select("StoreID", "StoreName", "Region", "LastUpdated")
               .orderBy("StoreID", "LastUpdated"))

display(store_b.groupBy("Region", F.length("Region").alias("len")).count().orderBy("Region"))

# COMMAND ----------

clean_preview = txn_b.filter("Quantity > 0 AND UnitPrice > 0 AND year IN (2024, 2025)")
no_match = clean_preview.join(prod_b.select("StockCode").distinct(), "StockCode", "left_anti")
print("no product match rows:", no_match.count())
display(no_match.groupBy("StockCode").count().orderBy(F.desc("count")).limit(10))

events = ret_b.groupBy("OriginalInvoiceNo", "StockCode").count()
display(events.groupBy(F.col("count").alias("return_events")).count().orderBy("return_events"))

# COMMAND ----------

audit = []  # 质量审计日志：每一步处理前后的行数

def log(step, before, after, affected, action):
    audit.append((step, before, after, affected, action))

n0 = txn_b.count()
s1 = txn_b.filter(F.col("Quantity") > 0)
n1 = s1.count()
s2 = s1.filter(F.col("UnitPrice") > 0)
n2 = s2.count()
s3 = s2.filter(F.year("InvoiceDate").isin(2024, 2025))
n3 = s3.count()

clean_txns = (s3
    .withColumn("is_guest", F.col("CustomerID").isNull())
    .select("InvoiceNo", "StockCode", "Quantity", "InvoiceDate", "UnitPrice",
            "CustomerID", "StoreID", "Channel", "is_guest"))

n_guest = clean_txns.filter("is_guest").count()

log("1. Quantity <= 0",                 n0, n1, n0 - n1, "drop")
log("2. UnitPrice <= 0",                n1, n2, n1 - n2, "drop")
log("3. InvoiceDate outside 2024-2025", n2, n3, n2 - n3, "drop")
log("4. NULL CustomerID",               n3, n3, n_guest, "retain, flag is_guest")

# COMMAND ----------

from pyspark.sql.window import Window

META = ["_ingest_timestamp", "_source_file", "_batch_id"]

def trim_strings(df):
    for name, dtype in df.dtypes:
        if dtype == "string":
            df = df.withColumn(name, F.trim(F.col(name)))
    return df

w_prod = Window.partitionBy("StockCode").orderBy(F.col("LastUpdated").desc())
products_s = (prod_b.drop(*META)
    .transform(trim_strings)
    .withColumn("LastUpdated", F.to_date("LastUpdated", "yyyy-MM-dd"))
    .withColumn("rn", F.row_number().over(w_prod))
    .filter("rn = 1")
    .drop("rn"))

w_store = Window.partitionBy("StoreID").orderBy(F.col("LastUpdated").desc())
stores_s = (store_b.drop(*META)
    .transform(trim_strings)
    .withColumn("Region", F.initcap("Region"))
    .withColumn("OpenDate", F.to_date("OpenDate", "yyyy-MM-dd"))
    .withColumn("LastUpdated", F.to_date("LastUpdated", "yyyy-MM-dd"))
    .withColumn("rn", F.row_number().over(w_store))
    .filter("rn = 1")
    .drop("rn"))

assert stores_s.select("Region").distinct().count() == 5, "Region 不是 5 个值"

log("5. products duplicate rows", prod_b.count(), products_s.count(),
    prod_b.count() - products_s.count(), "keep latest LastUpdated")
log("6. stores duplicate rows", store_b.count(), stores_s.count(),
    store_b.count() - stores_s.count(), "keep latest LastUpdated")

# COMMAND ----------

n_nomatch = clean_txns.join(products_s.select("StockCode"), "StockCode", "left_anti").count()
log("7. StockCode no product match", n3, n3, n_nomatch, "retain, product cols NULL in Gold")

# COMMAND ----------

returns_agg = (ret_b
    .groupBy("OriginalInvoiceNo", "StockCode")
    .agg(F.sum("Quantity").alias("returned_qty"),
         F.count("*").alias("return_events")))

unified = (clean_txns
    .join(returns_agg,
          (clean_txns.InvoiceNo == returns_agg.OriginalInvoiceNo) &
          (clean_txns.StockCode == returns_agg.StockCode),
          how="left")
    .withColumn("returned_quantity", F.coalesce("returned_qty", F.lit(0)))
    .withColumn("net_quantity", F.col("Quantity") - F.col("returned_quantity"))
    .withColumn("is_return", F.col("returned_qty").isNotNull()))

unified = (unified
    .drop(returns_agg.StockCode)
    .drop("OriginalInvoiceNo")
    .drop("returned_qty"))

assert unified.count() == clean_txns.count(), "fan-out: row count changed after the join"
assert unified.filter("net_quantity < 0").count() == 0, "returned more units than sold"

# 孤立退货：找不到对应销售行的退货
n_ret_keys = returns_agg.count()
n_orphan = returns_agg.join(clean_txns,
    (returns_agg.OriginalInvoiceNo == clean_txns.InvoiceNo) &
    (returns_agg.StockCode == clean_txns.StockCode), "left_anti").count()
log("8. orphan returns", n_ret_keys, n_ret_keys - n_orphan, n_orphan, "excluded by left join")

# 对照实验：不先聚合、直接 join 会怎样
naive_rows = clean_txns.join(ret_b,
    (clean_txns.InvoiceNo == ret_b.OriginalInvoiceNo) &
    (clean_txns.StockCode == ret_b.StockCode), "left").count()
print(f"naive join rows: {naive_rows:,}  vs  correct: {clean_txns.count():,}  "
      f"→ fan-out prevented: {naive_rows - clean_txns.count():,}")

# COMMAND ----------

audit_df = spark.createDataFrame(audit,
    ["step", "rows_before", "rows_after", "rows_affected", "action"])
display(audit_df)

def write_silver(df, name):
    (df.write.format("delta")
       .mode("overwrite")
       .option("overwriteSchema", "true")
       .saveAsTable(f"{SILVER}.{name}"))

write_silver(unified, "unified_txns")
write_silver(products_s, "products")
write_silver(stores_s, "stores")
write_silver(audit_df, "quality_audit")  # 审计日志落表，便于追溯每次运行的质量决策

# COMMAND ----------

for t in ["unified_txns", "products", "stores"]:
    print(t, spark.table(f"{SILVER}.{t}").count())

u = spark.table(f"{SILVER}.unified_txns")
print("is_return lines:", u.filter("is_return").count())
print("lines with return_events > 1:", u.filter("return_events > 1").count())

display(u.filter("return_events > 1")
         .select("InvoiceNo",
                 F.col("Quantity").alias("gross_qty"),
                 F.col("returned_quantity").alias("returned_qty"),
                 F.col("net_quantity").alias("net_qty"))
         .limit(5))

display(spark.table(f"{SILVER}.stores").groupBy("Region").count().orderBy("Region"))