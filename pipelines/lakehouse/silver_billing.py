"""Silver, billing part: one correct row per invoice, credit note and payment, plus the price history.

Bronze holds text. Here it becomes real numbers and dates. A value that cannot be converted turns
empty instead of stopping the run. Each row is then tested against the rules of its feed:
- Good rows go to Silver.
- Broken rows go to quarantine, with the reasons and the row exactly as it arrived.
Both sides use the same rules, so a row can never fall between them.
"""

from functools import reduce

from pyspark import pipelines as dp
from pyspark.sql import Window
from pyspark.sql import functions as F

catalog = spark.conf.get("leakage.catalog", "workspace")
env = spark.conf.get("leakage.env", "dev")
bronze = f"{catalog}.{env}_bronze"
silver = f"{catalog}.{env}_silver"


def convert(column, kind):
    if kind == "STRING":
        return F.expr(f"nullif(trim({column}), '')").alias(column)
    return F.expr(f"try_cast({column} AS {kind})").alias(column)


good_rows_of, broken_rows_of = [], []  # one function per feed, used by the two views below


def billing_feed(feed, table, key, sequence, columns, rules, recognise_by, comment):
    """Build the Silver table of one feed and send its broken rows to quarantine.

    rules: the reason to give, and the test that a good row passes. A test must never come out empty.
    recognise_by: how to tell that a later row corrects a broken one. The first one that is filled counts.
    """

    def typed(reader):
        return reader.table(f"{bronze}.{feed}").select(
            *[convert(name, kind) for name, kind in columns.items()],
            F.to_json(F.struct(*columns)).alias("received_row"),
            "_source_file", "_delivered_on", "_loaded_at")

    @dp.temporary_view(name=f"{table}_rows")
    @dp.expect_all_or_drop(rules)
    def good():
        return typed(spark.readStream).select(*columns)

    dp.create_streaming_table(name=f"{silver}.{table}", comment=comment, table_properties={"quality": "silver"})
    # Keep the newest row for each key. A repeat changes nothing, however late it arrives.
    dp.create_auto_cdc_flow(
        target=f"{silver}.{table}", source=f"{table}_rows", keys=[key], sequence_by=sequence, stored_as_scd_type=1)

    def broken_rows():
        problems = F.array_compact(F.array(*[F.when(~F.expr(test), F.lit(reason)) for reason, test in rules.items()]))
        return (
            typed(spark.readStream)
            .withColumn("problems", problems)
            .where(F.size("problems") > 0)
            .select(
                F.lit(feed).alias("feed"), F.col(key).alias("record_id"), "problems", "received_row",
                F.coalesce(*[F.expr(k) for k in recognise_by]).alias("match_key"),
                F.col("_source_file").alias("source_file"), F.col("_delivered_on").alias("delivered_on"),
                F.col("_loaded_at").alias("loaded_at"))
        )

    def good_rows():
        return typed(spark.read).where(" AND ".join(f"({test})" for test in rules.values())).select(
            F.lit(feed).alias("feed"), F.col(key).alias("record_id"),
            F.array(*[F.expr(k) for k in recognise_by]).alias("match_keys"),
            F.col(sequence).alias("version_at"), "amount", F.col("_delivered_on").alias("delivered_on"))

    good_rows_of.append(good_rows)
    broken_rows_of.append(broken_rows)


AMOUNT = {
    "amount is missing or not a number": "amount IS NOT NULL",
    "amount is negative": "coalesce(amount, 0) >= 0",
}
VERSION = {"update time cannot be read": "updated_at IS NOT NULL"}  # without it, nobody can say which row is newer

# tax_code stays in Bronze, because no rule needs it. Silver takes only the columns it uses,
# so a new column in the source files cannot break it.
billing_feed(
    "invoices", "invoice", "invoice_id", "updated_at",
    columns={"invoice_id": "STRING", "contract_id": "STRING", "period_start": "DATE", "issued_on": "DATE",
             "due_on": "DATE", "price": "BIGINT", "discount_pct": "INT", "amount": "BIGINT", "status": "STRING",
             "updated_at": "TIMESTAMP"},
    rules={"invoice ID is missing": "invoice_id IS NOT NULL", "contract ID is missing": "contract_id IS NOT NULL",
           "billing period cannot be read": "period_start IS NOT NULL", "due date cannot be read": "due_on IS NOT NULL",
           "price is missing or not a number": "price IS NOT NULL",
           "discount is missing or not a number": "discount_pct IS NOT NULL", **AMOUNT, **VERSION},
    # An invoice that lost its ID is still the bill of one contract for one month.
    recognise_by=["invoice_id", "concat_ws('/', contract_id, period_start)"],
    comment="Invoices, latest correction")

billing_feed(
    "credit_notes", "credit_note", "credit_note_id", "updated_at",
    columns={"credit_note_id": "STRING", "invoice_id": "STRING", "issued_on": "DATE", "amount": "BIGINT",
             "reason": "STRING", "updated_at": "TIMESTAMP"},
    rules={"credit note ID is missing": "credit_note_id IS NOT NULL", "invoice ID is missing": "invoice_id IS NOT NULL",
           **AMOUNT, **VERSION},
    recognise_by=["credit_note_id"],
    comment="Credit notes with their typed reasons")

billing_feed(
    "payments", "payment", "payment_id", "paid_at",
    columns={"payment_id": "STRING", "invoice_id": "STRING", "type": "STRING", "status": "STRING",
             "amount": "BIGINT", "method": "STRING", "paid_at": "TIMESTAMP"},
    rules={"payment ID is missing": "payment_id IS NOT NULL", "invoice ID is missing": "invoice_id IS NOT NULL",
           "payment time cannot be read": "paid_at IS NOT NULL", **AMOUNT},
    recognise_by=["payment_id"],
    comment="Payments, refunds and failed attempts, each once")


@dp.temporary_view(name="good_rows")
def good_rows():
    """Every billing row that passed its rules, repeats included. quality.py counts with it."""
    return reduce(lambda a, b: a.unionByName(b), [rows() for rows in good_rows_of])


@dp.temporary_view(name="broken_billing_rows")
def broken_billing_rows():
    """Every billing row that failed a rule. quality.py puts them in quarantine."""
    return reduce(lambda a, b: a.unionByName(b), [rows() for rows in broken_rows_of])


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
