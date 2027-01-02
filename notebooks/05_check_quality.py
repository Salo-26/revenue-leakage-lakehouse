# Databricks notebook source
# MAGIC %md
# MAGIC # 05 Check quality
# MAGIC Answers one question after each pipeline run: is it safe to build money figures on this data?
# MAGIC
# MAGIC If a file is incomplete or a row is lost, this notebook fails on purpose. In Phase 6 that failure stops the daily job.

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("env", "dev")

catalog = dbutils.widgets.get("catalog")
env = dbutils.widgets.get("env")
bronze = f"{catalog}.{env}_bronze"
silver = f"{catalog}.{env}_silver"
ops = f"{catalog}.{env}_ops"

# COMMAND ----------

from pyspark.sql import functions as F

problems = []


def report(name, bad, detail):
    print(f"{'PROBLEM' if bad else 'OK':8}{name}: {detail}")
    if bad:
        problems.append(name)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Did every file arrive whole?
# MAGIC Row counts and rupee totals, compared with the control files.

# COMMAND ----------

files = spark.table(f"{ops}.file_check")
incomplete = files.where("NOT is_complete")
file_count, incomplete_count = files.count(), incomplete.count()
report("Files", incomplete_count, f"{file_count:,} checked, {incomplete_count} incomplete")
if incomplete_count:
    display(incomplete.orderBy("path"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Is every row accounted for?
# MAGIC Received = loaded + repeats or older versions + quarantined. The last two columns must be zero.

# COMMAND ----------

balance = spark.table(f"{ops}.reconciliation").orderBy("feed")
display(balance.select("feed", "received", "loaded", "repeats_or_older", "quarantined", "unexplained", "amount_difference"))

for b in balance.collect():
    report(b.feed, b.unexplained != 0 or b.amount_difference != 0,
           f"{b.received:,} received, {b.unexplained} unexplained, {b.amount_difference} rupees of difference")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Check it a second way, by ID
# MAGIC Counts can agree by luck, for example when one row is lost and another is doubled. IDs cannot.

# COMMAND ----------

FEEDS = {"invoices": ("invoice", "invoice_id"), "credit_notes": ("credit_note", "credit_note_id"), "payments": ("payment", "payment_id")}
status = spark.table(f"{ops}.quarantine_status")


def compare_by_id(feed, rows):
    """Compare the given Silver rows with Bronze. Returns how many records are lost, doubled or changed."""
    key = FEEDS[feed][1]
    received = spark.table(f"{bronze}.{feed}").select(
        F.trim(key).alias("id"), F.expr("try_cast(amount AS BIGINT)").alias("amount")).where("id <> ''")
    kept = rows.select(F.col(key).alias("id"), "amount")
    waiting = status.where((F.col("feed") == feed) & (F.col("status") == "Waiting")).select(F.col("record_id").alias("id"))
    return {
        "lost": received.select("id").distinct().join(kept, "id", "left_anti").join(waiting, "id", "left_anti").count(),
        "doubled": kept.groupBy("id").count().where("count > 1").count(),
        "changed": kept.join(received, ["id", "amount"], "left_anti").count(),
    }


for feed, (table, key) in FEEDS.items():
    found = compare_by_id(feed, spark.table(f"{silver}.{table}"))
    report(f"{feed} by ID", any(found.values()), ", ".join(f"{n} {what}" for what, n in found.items()))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Would this check notice a real mistake?
# MAGIC A check that never fails proves nothing. Here the payments are damaged on purpose, in memory only. No table is changed.

# COMMAND ----------

payments = spark.table(f"{silver}.payment")
victims = [r.payment_id for r in payments.orderBy("payment_id").select("payment_id").limit(3).collect()]
is_victim = F.col("payment_id").isin(victims)

damage = {
    "lost": ("3 payments removed", payments.where(~is_victim)),
    "doubled": ("3 payments counted twice", payments.unionByName(payments.where(is_victim))),
    "changed": ("1 rupee added to 3 payments", payments.withColumn("amount", F.when(is_victim, F.col("amount") + 1).otherwise(F.col("amount")))),
}
for what, (story, rows) in damage.items():
    found = compare_by_id("payments", rows)[what]
    report(f"Test, {story}", found != 3, f"{found} {what} found")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. What is in quarantine?

# COMMAND ----------

totals = status.agg(F.count("*").alias("rows"), F.sum((F.col("status") == "Waiting").cast("int")).alias("waiting")).first()
received = spark.table(f"{ops}.reconciliation").agg(F.sum("received")).first()[0]
print(f"{totals.rows} of {received:,} rows were quarantined ({totals.rows / received:.3%}). Still waiting for a correction: {totals.waiting or 0}")

display(status.groupBy("feed", F.concat_ws(", ", "problems").alias("problem"), "status")
        .agg(F.count("*").alias("rows"), F.round(F.avg("days_to_correct"), 1).alias("average_days_to_correct"))
        .orderBy("feed", "problem", "status"))

waiting = status.where("status = 'Waiting'")
if totals.waiting:
    display(waiting.select("feed", "problems", "delivered_on", "received_row").orderBy("delivered_on"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Score the quarantine
# MAGIC The generator keeps a list of every row it broke. The pipeline has never seen that list, so this is a fair test.

# COMMAND ----------

REASONS = {
    "missing invoice_id": "invoice ID is missing",
    "unreadable date": "billing period cannot be read",
    "negative amount": "amount is negative",
    "text in amount": "amount is missing or not a number",
}
reason = F.create_map(*[F.lit(x) for pair in REASONS.items() for x in pair])
last_day = files.agg(F.max("delivered_on")).first()[0]

planted = (
    spark.read.option("header", True).csv(f"/Volumes/{catalog}/{env}_ops/answer_key/bad_rows.csv")
    .select(F.split("file", "/")[0].alias("feed"), F.to_date(F.split("file", "/")[1]).alias("delivered_on"),
            "record_id", reason[F.col("problem")].alias("problem"))
    .where(F.col("delivered_on") <= F.lit(last_day))
)
caught = status.select(
    "feed", "delivered_on",
    # The list names an invoice by its contract, because the invoice ID may be the part that is missing.
    F.when(F.col("feed") == "invoices", F.get_json_object("received_row", "$.contract_id")).otherwise(F.col("record_id")).alias("record_id"),
    F.explode("problems").alias("problem"))

planted_count = planted.count()
missed, not_listed = planted.exceptAll(caught).count(), caught.exceptAll(planted).count()
report("Quarantine score", missed or not_listed,
       f"{planted_count - missed} of {planted_count} broken rows caught with the right reason, {not_listed} other rows held")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Warnings
# MAGIC These rows are good, but they name a record we do not have yet. They are kept, because the other record may be late.

# COMMAND ----------

links = spark.table(f"{ops}.missing_link")
link_count = links.count()
print(f"Rows that name a missing record: {link_count}")
if link_count:
    display(links.groupBy("feed", "missing").count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Stop or go

# COMMAND ----------

if problems:
    raise ValueError("STOP. Do not build Gold. Look at: " + ", ".join(problems))
print("GO. Every row is accounted for.")
