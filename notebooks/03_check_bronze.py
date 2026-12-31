# Databricks notebook source
# MAGIC %md
# MAGIC # 03 Check Bronze
# MAGIC Compares every file in Bronze with the control file its source sent. Run it after each pipeline run.
# MAGIC
# MAGIC A file loaded twice, half loaded or missing shows up as a problem here.

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("env", "dev")

catalog = dbutils.widgets.get("catalog")
env = dbutils.widgets.get("env")
bronze = f"{catalog}.{env}_bronze"

# COMMAND ----------

from functools import reduce

from pyspark.sql import functions as F

feeds = ["crm_events", "crm_rereads", "invoices", "credit_notes", "payments", "price_list"]

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. What the source says it sent

# COMMAND ----------

control_schema = "business_date STRING, files ARRAY<STRUCT<path STRING, feed STRING, row_count BIGINT, amount_total BIGINT>>"

promised = (
    spark.table(f"{bronze}.control")
    .select(F.from_json("value", control_schema).alias("c"))
    .select(F.explode("c.files").alias("f"))
    .select("f.path", "f.feed", F.col("f.row_count").alias("rows_promised"))
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. What Bronze holds

# COMMAND ----------

def rows_per_file(feed):
    path = F.regexp_extract("_source_file", r"/files/(.+)$", 1)
    return (
        spark.table(f"{bronze}.{feed}")
        .groupBy(path.alias("path"))
        .agg(F.count("*").alias("rows_loaded"))
        .withColumn("loaded_feed", F.lit(feed))
    )


loaded = reduce(lambda a, b: a.unionByName(b), [rows_per_file(feed) for feed in feeds])

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Compare
# MAGIC The full outer join also finds files that only one side knows about.

# COMMAND ----------

files = (
    promised.join(loaded, "path", "full")
    .withColumn("feed", F.coalesce("feed", "loaded_feed"))
    .fillna(0, ["rows_promised", "rows_loaded"])
    .withColumn("problem", F.col("rows_promised") != F.col("rows_loaded"))
)

summary = files.groupBy("feed").agg(
    F.count("*").alias("files"),
    F.sum("rows_promised").alias("rows_promised"),
    F.sum("rows_loaded").alias("rows_loaded"),
    F.sum(F.col("problem").cast("int")).alias("problem_files"),
).orderBy("feed")
display(summary)

totals = files.agg(F.count("*").alias("files"), F.sum("rows_loaded").alias("rows")).first()
problems = files.where("problem").select("path", "rows_promised", "rows_loaded").orderBy("path").collect()

for p in problems[:20]:
    print(f"{p.path}: promised {p.rows_promised}, loaded {p.rows_loaded}")
print(f"Checked {totals.files} files and {totals.rows:,} rows. Problem files: {len(problems)}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Did the new invoice column load correctly?
# MAGIC From April the billing files have a `tax_code` column in the middle. If columns were read by position,
# MAGIC every value after it would move one place and `status` would hold the wrong thing.

# COMMAND ----------

invoices = spark.table(f"{bronze}.invoices")
wrong_status = invoices.where("status IS NULL OR status NOT IN ('ISSUED', 'CANCELLED')").count()
print("Invoice rows with a value in the wrong column:", wrong_status)

if "tax_code" in invoices.columns:
    invoices.groupBy(F.date_format("_delivered_on", "yyyy-MM").alias("month")).agg(
        F.count("*").alias("rows"), F.count("tax_code").alias("rows_with_tax_code")
    ).orderBy("month").show()
else:
    print("No tax_code column yet. It arrives with the April files.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Was anything set aside while reading?
# MAGIC Auto Loader puts values that fit no column into `_rescued_data` and never drops them silently.

# COMMAND ----------

rescued = {
    feed: spark.table(f"{bronze}.{feed}").where("_rescued_data IS NOT NULL").count()
    for feed in ["invoices", "credit_notes", "payments", "price_list"]
}
print("Rescued rows:", rescued)

# COMMAND ----------

if problems or wrong_status or any(rescued.values()):
    print("Bronze has problems. Look at the results above before moving on.")
else:
    print("Bronze matches every control file.")
