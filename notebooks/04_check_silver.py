# Databricks notebook source
# MAGIC %md
# MAGIC # 04 Check Silver
# MAGIC Works out the CRM tables a second time, with plain PySpark and no AUTO CDC, and compares the two results.
# MAGIC Two independent methods that agree are strong evidence that both are right.

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("env", "dev")

catalog = dbutils.widgets.get("catalog")
env = dbutils.widgets.get("env")
bronze = f"{catalog}.{env}_bronze"
silver = f"{catalog}.{env}_silver"

# COMMAND ----------

from pyspark.sql import Window
from pyspark.sql import functions as F

problems = []


def report(name, bad, detail):
    print(f"{'PROBLEM' if bad else 'OK':8}{name}: {detail}")
    if bad:
        problems.append(name)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Replay every change by hand
# MAGIC Put the events of each record in order. For each column, take the last event that really touched it.
# MAGIC That is the whole idea behind partial updates.

# COMMAND ----------

changes = (
    spark.table(f"{silver}.crm_change")
    .where("change_type NOT LIKE 'GAP%'")
    .dropDuplicates(["entity", "record_id", "commit_at", "commit_number", "position"])
)
in_order = Window.partitionBy("record_id").orderBy("commit_at", "commit_number", "position")
so_far = in_order.rowsBetween(Window.unboundedPreceding, Window.currentRow)


def replay(entity, key, columns):
    def value(field):
        touched = (F.col("change_type") != "DELETE") & (
            (F.col("change_type") != "UPDATE") | F.array_contains("changed_fields", field))
        # The struct keeps "changed to empty" apart from "not touched".
        return F.last(F.when(touched, F.struct(F.col(f"record.{field}").alias("v"))), ignorenulls=True).over(so_far)["v"]

    return changes.where(F.col("entity") == entity).select(
        F.col("record_id").alias(key),
        *[value(field).alias(name) for name, field in columns.items()],
        "change_type",
        F.col("commit_at").alias("valid_from"),
        F.lead("commit_at").over(in_order).alias("valid_to"),
    )


def joined_up(history, key, columns):
    """Join versions that follow each other with the same values. Only real changes should count."""
    by_time = Window.partitionBy(key).orderBy("valid_from")
    values = F.struct(*columns)
    unchanged = F.lag(values).over(by_time).eqNullSafe(values) & F.lag("valid_to").over(by_time).eqNullSafe(F.col("valid_from"))
    return (
        history.withColumn("starts_new", F.when(unchanged, 0).otherwise(1))
        .withColumn("version", F.sum("starts_new").over(by_time))
        .groupBy(key, *columns, "version")
        .agg(F.min("valid_from").alias("valid_from"), F.max_by("valid_to", "valid_from").alias("valid_to"))
        .drop("version")
    )


def differences(actual, expected):
    only_actual, only_expected = actual.exceptAll(expected), expected.exceptAll(actual)
    return only_actual.withColumn("found_in", F.lit("Silver only")).unionByName(
        only_expected.withColumn("found_in", F.lit("Replay only")))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Contract history

# COMMAND ----------

CONTRACT = {
    "contract_number": "ContractNumber", "account_id": "AccountId", "deal_id": "Opportunity__c", "status": "Status",
    "start_date": "StartDate", "end_date": "End_Date__c", "plan_code": "Plan_Code__c", "seats": "Seats__c",
    "monthly_price": "Monthly_Price__c", "discount_pct": "Discount_Pct__c", "description": "Description",
}
expected = replay("Contract", "contract_id", CONTRACT).where(
    "change_type <> 'DELETE' AND (valid_to IS NULL OR valid_to > valid_from)").drop("change_type")
contract = spark.table(f"{silver}.contract")

diff = differences(*[joined_up(h.select(expected.columns), "contract_id", CONTRACT) for h in (contract, expected)])
diff_count = diff.count()
stats = contract.agg(
    F.count("*").alias("versions"), F.countDistinct("contract_id").alias("contracts"),
    F.sum(F.col("is_current").cast("int")).alias("open")).first()
report("Contract history", diff_count, f"{stats.versions:,} versions of {stats.contracts:,} contracts, {stats.open:,} still open, {diff_count} differences")

crowded = contract.where("is_current").groupBy("contract_id").count().where("count > 1").count()
report("One open version per contract", crowded, f"{crowded} contracts have more than one")

# The hardest case: a contract is deleted, and an older edit to it turns up in a later file.
deletes = changes.where("entity = 'Contract' AND change_type = 'DELETE'").select(
    "record_id", F.col("commit_at").alias("deleted_at"), F.col("delivered_on").alias("delete_delivered_on"))
late_edits = changes.where("change_type = 'UPDATE'").join(deletes, "record_id").where(
    "commit_at < deleted_at AND delivered_on > delete_delivered_on").count()
print(f"        Edits that arrived after their contract was already deleted: {late_edits}")

if diff_count:
    display(diff.orderBy("contract_id", "valid_from").limit(20))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Accounts and deals

# COMMAND ----------

ACCOUNT = {"account_name": "Name", "industry": "Industry", "phone": "Phone", "city": "BillingCity", "region": "Region__c"}
DEAL = {"deal_name": "Name", "account_id": "AccountId", "stage": "StageName", "amount": "Amount", "close_date": "CloseDate"}

for table, entity, key, columns in [("account", "Account", "account_id", ACCOUNT), ("deal", "Opportunity", "deal_id", DEAL)]:
    expected = replay(entity, key, columns).where("valid_to IS NULL AND change_type <> 'DELETE'").select(key, *columns)
    actual = spark.table(f"{silver}.{table}")
    diff = differences(actual.select(key, *columns), expected)
    diff_count = diff.count()
    report(f"Latest {table}s", diff_count, f"{actual.count():,} rows, {diff_count} differences")
    if diff_count:
        display(diff.orderBy(key).limit(20))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Invoices, credit notes and payments
# MAGIC Each ID must appear once. No ID that had at least one good row may be missing.

# COMMAND ----------

GOOD = {
    "invoice": ("invoices", "invoice_id", "try_cast(amount AS BIGINT) >= 0 AND try_cast(period_start AS DATE) IS NOT NULL AND trim(invoice_id) <> ''"),
    "credit_note": ("credit_notes", "credit_note_id", "try_cast(amount AS BIGINT) >= 0 AND trim(invoice_id) <> ''"),
    "payment": ("payments", "payment_id", "try_cast(amount AS BIGINT) >= 0 AND trim(invoice_id) <> ''"),
}
for table, (feed, key, is_good) in GOOD.items():
    received = spark.table(f"{bronze}.{feed}")
    good = received.where(is_good)
    rows, good_rows, good_ids = received.count(), good.count(), good.select(key).distinct().count()
    kept = spark.table(f"{silver}.{table}").count()
    report(table, kept != good_ids,
           f"{rows:,} received = {kept:,} kept + {good_rows - good_ids:,} repeats or older versions + {rows - good_rows:,} broken")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Price history and gaps

# COMMAND ----------

display(spark.table(f"{silver}.price_list").orderBy("plan_code", "valid_from"))

gaps = spark.table(f"{silver}.crm_gap")
waiting = gaps.where("NOT is_resolved").count()
print(f"Changes that arrived without details: {gaps.count()}, still waiting for the full record: {waiting}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. One contract from start to finish
# MAGIC A contract whose discount was removed. Compare the events with the history they produce.

# COMMAND ----------

example = (
    changes.where("entity = 'Contract' AND change_type = 'UPDATE' AND array_contains(changed_fields, 'Discount_Pct__c') AND record.Discount_Pct__c IS NULL")
    .orderBy("commit_at", "record_id").first()
)
if example:
    print("Contract", example.record_id)
    display(changes.where(F.col("record_id") == example.record_id).orderBy("commit_at", "position").select(
        "commit_at", "change_type", F.expr("record.Monthly_Price__c").alias("price_in_event"),
        F.expr("record.Discount_Pct__c").alias("discount_in_event"), "changed_fields"))
    display(contract.where(F.col("contract_id") == example.record_id).orderBy("valid_from").select(
        "valid_from", "valid_to", "monthly_price", "discount_pct", "seats", "is_current"))

# COMMAND ----------

if problems:
    print("Look at these before moving on:", ", ".join(problems))
else:
    print("Silver matches an independent replay of every change.")
