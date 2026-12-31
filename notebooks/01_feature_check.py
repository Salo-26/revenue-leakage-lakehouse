# Databricks notebook source
# MAGIC %md
# MAGIC # 01 Feature check
# MAGIC Tests every Databricks feature the design depends on, before any real work is built on it.
# MAGIC
# MAGIC Run `00_setup` and the `partial_update_check` pipeline first.

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("env", "dev")
dbutils.widgets.text("ai_model", "")  # for example a name that starts with system.ai.

catalog = dbutils.widgets.get("catalog")
env = dbutils.widgets.get("env")
ai_model = dbutils.widgets.get("ai_model").strip()

ops = f"{catalog}.{env}_ops"
volume = f"/Volumes/{catalog}/{env}_landing/files"

# COMMAND ----------

# MAGIC %md
# MAGIC ## The check runner
# MAGIC One failed feature must not hide the others, so each check records its result and the notebook carries on.

# COMMAND ----------

import json
import uuid
from datetime import datetime, timezone

from pyspark.sql import functions as F

results = []


class NotRun(Exception):
    """The check needs a manual step that has not been done yet."""


def run_check(feature, required, func):
    try:
        status, detail = "PASS", func()
    except NotRun as e:
        status, detail = "NOT RUN", str(e)
    except Exception as e:
        # The first line of a Spark error holds the cause. The rest is a long trace.
        first_line = (str(e).splitlines() or [""])[0]
        status, detail = "FAIL", f"{type(e).__name__}: {first_line[:300]}"
    results.append((feature, required, status, detail, datetime.now(timezone.utc)))
    print(f"{status:8} {feature}: {detail}")


def expect(actual, expected, what):
    if actual != expected:
        raise ValueError(f"{what}: expected {expected}, got {actual}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Delta tables: clustering, MERGE and history

# COMMAND ----------

delta_table = f"{ops}.check_delta"


def check_merge():
    spark.sql(f"CREATE OR REPLACE TABLE {delta_table} (id INT, amount INT) CLUSTER BY (id)")
    spark.sql(f"INSERT INTO {delta_table} VALUES (1, 10), (2, 20)")
    spark.sql(f"""
        MERGE INTO {delta_table} t
        USING (SELECT * FROM VALUES (2, 99), (3, 30) AS v(id, amount)) s
        ON t.id = s.id
        WHEN MATCHED THEN UPDATE SET t.amount = s.amount
        WHEN NOT MATCHED THEN INSERT (id, amount) VALUES (s.id, s.amount)
    """)
    rows = {r.id: r.amount for r in spark.table(delta_table).collect()}
    expect(rows, {1: 10, 2: 99, 3: 30}, "Rows after MERGE")
    return "Clustered table created, 1 row updated and 1 row inserted"


def check_time_travel():
    merge = (
        spark.sql(f"DESCRIBE HISTORY {delta_table}")
        .where("operation = 'MERGE'")
        .orderBy(F.desc("version"))
        .first()
    )
    before = spark.sql(f"SELECT amount FROM {delta_table} VERSION AS OF {merge.version - 1} WHERE id = 2").first()
    expect(before.amount, 20, "Amount before MERGE")
    return "The value from before the MERGE can still be read"


run_check("Delta MERGE and clustering", True, check_merge)
run_check("Delta time travel", True, check_time_travel)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Auto Loader: read only new files
# MAGIC Lands two rows, loads them, loads again with nothing new, then lands one more row.

# COMMAND ----------

def check_auto_loader():
    base = f"{volume}/_feature_check/{uuid.uuid4().hex}"
    target = f"{ops}.check_auto_loader"
    spark.sql(f"DROP TABLE IF EXISTS {target}")

    def land(file_name, rows):
        text = "\n".join(json.dumps(r) for r in rows)
        dbutils.fs.put(f"{base}/in/{file_name}", text, True)

    def load():
        query = (
            spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "json")
            .option("cloudFiles.schemaLocation", f"{base}/_schema")
            .load(f"{base}/in")
            .withColumn("source_file", F.col("_metadata.file_path"))
            .writeStream.option("checkpointLocation", f"{base}/_checkpoint")
            .trigger(availableNow=True)  # process what is there, then stop
            .toTable(target)
        )
        query.awaitTermination()
        return spark.table(target).count()

    try:
        land("day1.json", [{"id": 1}, {"id": 2}])
        expect(load(), 2, "Rows after the first load")
        expect(load(), 2, "Rows after a rerun with no new files")
        land("day2.json", [{"id": 3}])
        expect(load(), 3, "Rows after one new file")
    finally:
        dbutils.fs.rm(base, True)
    return "A rerun loaded 0 rows, and a new file loaded only its own row"


run_check("Auto Loader incremental load", True, check_auto_loader)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Partial updates with history
# MAGIC This is the riskiest part of the design. It reads the table written by the `partial_update_check` pipeline.
# MAGIC
# MAGIC | Contract | Price | Discount | Current? | Why |
# MAGIC | --- | --- | --- | --- | --- |
# MAGIC | C1 | 1000 | 10 | no | As created |
# MAGIC | C1 | 1200 | 10 | no | Price changed, discount kept |
# MAGIC | C1 | 1200 | empty | yes | Discount cleared, price kept |
# MAGIC | C2 | 500 | 5 | no | Deleted, so its history row is closed |

# COMMAND ----------

expected_history = [
    ("C1", 1000, 10, False),
    ("C1", 1200, 10, False),
    ("C1", 1200, None, True),
    ("C2", 500, 5, False),
]


def check_partial_updates():
    table = f"{ops}.partial_update_history"
    if not spark.catalog.tableExists(table):
        raise NotRun("Run the partial_update_check pipeline, then run this cell again")
    rows = spark.table(table).orderBy("contract_id", "__START_AT").collect()
    actual = [(r["contract_id"], r["price"], r["discount_pct"], r["__END_AT"] is None) for r in rows]
    expect(actual, expected_history, "History rows")
    return "Cleared and unchanged fields are told apart, and history is correct"


run_check("AUTO CDC partial updates with history", False, check_partial_updates)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. AI models
# MAGIC Optional. If both fail, the project uses a small model on your laptop in Phase 8.

# COMMAND ----------

note = "cust says seats removed in Mar, still charged"


def check_ai_classify():
    row = spark.sql(f"""
        SELECT to_json(ai_classify(
            '{note}',
            '["late cancellation", "pricing error", "service outage", "unknown"]',
            map('version', '2.1')
        )) AS answer
    """).first()
    if not row.answer or '"value"' not in row.answer:
        raise ValueError(f"No label returned: {row.answer}")
    return row.answer[:300]


def check_ai_query():
    if not ai_model:
        raise NotRun("Enter a model name in the ai_model box at the top, then run this cell again")
    row = spark.sql(f"SELECT ai_query('{ai_model}', 'Reply with the single word OK') AS answer").first()
    return f"{ai_model} answered: {str(row.answer)[:100]}"


run_check("AI: ai_classify", False, check_ai_classify)
run_check("AI: ai_query with a named model", False, check_ai_query)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Save and summarise
# MAGIC Results are appended, so you can see when a feature started or stopped working.

# COMMAND ----------

results_schema = "feature STRING, required BOOLEAN, status STRING, detail STRING, checked_at TIMESTAMP"

# Rerunning one cell adds a second result for that check. Keep only the latest.
latest = list({r[0]: r for r in results}.values())

summary = spark.createDataFrame(latest, results_schema)
summary.write.mode("append").saveAsTable(f"{ops}.feature_check")
display(summary)

blocked = [r[0] for r in latest if r[1] and r[2] != "PASS"]
open_items = [r[0] for r in latest if not r[1] and r[2] != "PASS"]

if blocked:
    print("Fix before Phase 1:", ", ".join(blocked))
else:
    print("All required features work. Ready for Phase 1.")
if open_items:
    print("Has a fallback, note it and carry on:", ", ".join(open_items))
