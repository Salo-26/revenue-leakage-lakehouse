# Databricks notebook source
# MAGIC %md
# MAGIC # 00 Setup
# MAGIC Creates everything the project needs before any data arrives. Safe to run more than once.

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("env", "dev")

catalog = dbutils.widgets.get("catalog")
env = dbutils.widgets.get("env")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. One schema per layer
# MAGIC The `dev_` prefix lets a separate `prod_` set live beside it later, in the same free workspace.

# COMMAND ----------

schemas = {
    "landing": "Raw files exactly as delivered",
    "bronze": "Every received row, unchanged",
    "silver": "Clean, de-duplicated data with contract history",
    "gold": "Expected billing, actual billing and leakage findings",
    "ops": "Run health, quality results and feature checks",
}

for name, comment in schemas.items():
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{env}_{name} COMMENT '{comment}'")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. A volume for the files
# MAGIC A volume is a governed folder. Files land here before they become tables.

# COMMAND ----------

spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.{env}_landing.files")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Test events for partial updates
# MAGIC Five contract changes, written out of order on purpose.
# MAGIC `None` can mean "not changed" or "cleared". Only `changed_fields` tells them apart.

# COMMAND ----------

events_table = f"{catalog}.{env}_ops.partial_update_events"

events_schema = """
    contract_id STRING, price INT, discount_pct INT, op STRING,
    commit_ts BIGINT, commit_no BIGINT, seq_no INT, changed_fields ARRAY<STRING>
"""

all_fields = ["contract_id", "price", "discount_pct"]

events = [
    # The discount is cleared. The price is empty only because it did not change.
    ("C1", None, None, "UPDATE", 300, 3, 1, ["discount_pct"]),
    ("C1", 1000, 10, "CREATE", 100, 1, 1, all_fields),
    # The price rises. The discount is empty only because it did not change.
    ("C1", 1200, None, "UPDATE", 200, 2, 1, ["price"]),
    ("C2", None, None, "DELETE", 500, 5, 1, []),
    ("C2", 500, 5, "CREATE", 400, 4, 1, all_fields),
]

# The table feeds a stream, so it is filled once and never replaced.
# Replacing it would break the stream's record of what it has already read.
spark.sql(f"CREATE TABLE IF NOT EXISTS {events_table} ({events_schema})")

if spark.table(events_table).count() == 0:
    spark.createDataFrame(events, events_schema).write.mode("append").saveAsTable(events_table)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Confirm

# COMMAND ----------

found = [r[0] for r in spark.sql(f"SHOW SCHEMAS IN {catalog}").collect() if r[0].startswith(f"{env}_")]
event_count = spark.table(events_table).count()

assert len(found) >= len(schemas), f"Expected {len(schemas)} schemas, found {found}"
assert event_count == len(events), f"Expected {len(events)} test events, found {event_count}"

print("Schemas:", ", ".join(sorted(found)))
print("Test events:", event_count)
print("Setup complete")
