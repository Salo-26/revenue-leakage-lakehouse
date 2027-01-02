"""Silver, billing part: one correct row per invoice, credit note and payment, plus the price history.

Bronze holds text. Here it becomes real numbers and dates. A value that cannot be converted turns
empty instead of stopping the run, and a row without the values we need is dropped and counted.
Phase 4 sends those rows to quarantine with a reason.
"""

from pyspark import pipelines as dp
from pyspark.sql import Window
from pyspark.sql import functions as F

catalog = spark.conf.get("leakage.catalog", "workspace")
env = spark.conf.get("leakage.env", "dev")
bronze = f"{catalog}.{env}_bronze"
silver = f"{catalog}.{env}_silver"


def text(column):
    return F.expr(f"nullif(trim({column}), '')").alias(column)


def convert(column, kind):
    return F.expr(f"try_cast({column} AS {kind})").alias(column)


def latest_per_key(table, key, sequence, rows, rules, comment):
    """Keep the newest row for each key. A repeat changes nothing, however late it arrives."""

    @dp.temporary_view(name=f"{table}_rows")
    @dp.expect_all_or_drop(rules)
    def source():
        return rows()

    dp.create_streaming_table(name=f"{silver}.{table}", comment=comment, table_properties={"quality": "silver"})
    dp.create_auto_cdc_flow(
        target=f"{silver}.{table}", source=f"{table}_rows", keys=[key], sequence_by=sequence, stored_as_scd_type=1)


# tax_code stays in Bronze, because no rule needs it. Silver takes only the columns it uses,
# so a new column in the source files cannot break it.
def invoice_rows():
    return spark.readStream.table(f"{bronze}.invoices").select(
        text("invoice_id"), text("contract_id"),
        convert("period_start", "DATE"), convert("issued_on", "DATE"), convert("due_on", "DATE"),
        convert("price", "BIGINT"), convert("discount_pct", "INT"), convert("amount", "BIGINT"),
        text("status"), convert("updated_at", "TIMESTAMP"))


def credit_note_rows():
    return spark.readStream.table(f"{bronze}.credit_notes").select(
        text("credit_note_id"), text("invoice_id"), convert("issued_on", "DATE"),
        convert("amount", "BIGINT"), text("reason"), convert("updated_at", "TIMESTAMP"))


def payment_rows():
    return spark.readStream.table(f"{bronze}.payments").select(
        text("payment_id"), text("invoice_id"), text("type"), text("status"),
        convert("amount", "BIGINT"), text("method"), convert("paid_at", "TIMESTAMP"))


AMOUNT = {"amount is a number, zero or more": "amount >= 0"}
VERSION = {"has an update time": "updated_at IS NOT NULL"}  # without it, nobody can say which row is newer

latest_per_key(
    "invoice", "invoice_id", "updated_at", invoice_rows,
    {"has an invoice id": "invoice_id IS NOT NULL", "has a contract": "contract_id IS NOT NULL",
     "has readable dates": "period_start IS NOT NULL AND due_on IS NOT NULL", **AMOUNT, **VERSION},
    "Invoices, latest correction")
latest_per_key(
    "credit_note", "credit_note_id", "updated_at", credit_note_rows,
    {"has an id": "credit_note_id IS NOT NULL", "names an invoice": "invoice_id IS NOT NULL", **AMOUNT, **VERSION},
    "Credit notes with their typed reasons")
latest_per_key(
    "payment", "payment_id", "paid_at", payment_rows,
    {"has an id": "payment_id IS NOT NULL", "names an invoice": "invoice_id IS NOT NULL",
     "has a time": "paid_at IS NOT NULL", **AMOUNT},
    "Payments, refunds and failed attempts, each once")


@dp.materialized_view(name=f"{silver}.price_list", comment="Price history, worked out by comparing the weekly copies")
def price_list():
    """The feed never says what changed. It only sends the whole list again every week."""
    copies = spark.read.table(f"{bronze}.price_list").select(
        "plan_code", "plan_name", convert("price_per_seat", "BIGINT"), F.col("_delivered_on").alias("copy_date")).distinct()

    # The day of the next copy ends this one. The newest copy has no next, so its prices stay open.
    dates = copies.select("copy_date").distinct().withColumn("next_copy", F.lead("copy_date").over(Window.orderBy("copy_date")))

    plan = Window.partitionBy("plan_code").orderBy("copy_date")
    same_as_before = (F.lag("price_per_seat").over(plan) == F.col("price_per_seat")) & (F.lag("next_copy").over(plan) == F.col("copy_date"))
    return (
        copies.join(dates, "copy_date")
        .withColumn("starts_new", F.when(same_as_before, 0).otherwise(1))
        .withColumn("version", F.sum("starts_new").over(plan))
        .groupBy("plan_code", "plan_name", "price_per_seat", "version")
        # max_by keeps an empty end for the newest copy. A plain max would skip it and close the price too early.
        .agg(F.min("copy_date").alias("valid_from"), F.expr("max_by(next_copy, copy_date)").alias("valid_to"))
        .drop("version")
    )
