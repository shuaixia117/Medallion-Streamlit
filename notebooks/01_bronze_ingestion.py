# Databricks notebook source
from pyspark.sql import functions as F
from datetime import datetime, timezone

SRC = "/Volumes/workspace/retail/raw/final_project_retail"
CATALOG_SCHEMA = "workspace.retail_bronze"
BATCH_ID = datetime.now(timezone.utc).strftime("bronze_%Y%m%d_%H%M%S")
# InvoiceDate 以 UTC 存储、代表本地购物时间；固定会话时区，避免 year/month/hour 被平移
spark.conf.set("spark.sql.session.timeZone", "UTC")

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG_SCHEMA}")

# 开发阶段：重跑前先删表，避免 append 模式重复写入
RESET = True
if RESET:
    for t in ["transactions", "products", "stores", "returns"]:
        spark.sql(f"DROP TABLE IF EXISTS {CATALOG_SCHEMA}.{t}")

print("Batch ID:", BATCH_ID)

# COMMAND ----------

def add_metadata(df):
    return (df
        .withColumn("_ingest_timestamp", F.current_timestamp())
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_batch_id", F.lit(BATCH_ID)))

txns = (spark.read.parquet(f"{SRC}/transactions/")
        .transform(add_metadata)
        .withColumn("year", F.year("InvoiceDate"))
        .withColumn("month", F.month("InvoiceDate")))

(txns.write.format("delta")
     .mode("append")
     .option("mergeSchema", "true")
     .partitionBy("year", "month")
     .saveAsTable(f"{CATALOG_SCHEMA}.transactions"))

# COMMAND ----------

for name in ["products", "stores", "returns"]:
    df = spark.read.parquet(f"{SRC}/{name}.parquet").transform(add_metadata)
    (df.write.format("delta")
       .mode("append")
       .option("mergeSchema", "true")
       .saveAsTable(f"{CATALOG_SCHEMA}.{name}"))
    print(f"{name} written")

# COMMAND ----------

for t in ["transactions", "products", "stores", "returns"]:
    print(t, spark.table(f"{CATALOG_SCHEMA}.{t}").count())

spark.table(f"{CATALOG_SCHEMA}.transactions").printSchema()

display(spark.sql(f"""
    SELECT year, COUNT(*) AS rows
    FROM {CATALOG_SCHEMA}.transactions
    GROUP BY year ORDER BY year
"""))