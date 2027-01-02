"""Quality: where broken rows wait, and the proof that no row was lost.

Every row that arrives must end in one of three places: loaded, recognised as a repeat or an
older version, or quarantined. These tables do that sum after every run.
"""

from functools import reduce

from pyspark import pipelines as dp
from pyspark.sql import functions as F

catalog = spark.conf.get("leakage.catalog", "workspace")
env = spark.conf.get("leakage.env", "dev")
bronze = f"{catalog}.{env}_bronze"
silver = f"{catalog}.{env}_silver"
ops = f"{catalog}.{env}_ops"


# ---- 1. Quarantine -----------------------------------------------------------

@dp.table(name=f"{ops}.quarantine", comment="Broken rows with the reasons, exactly as they arrived", table_properties={"quality": "quarantine"})
def quarantine():
    """The rules live beside each Silver table, in silver_billing.py and silver_crm.py."""
    return spark.readStream.table("broken_billing_rows").unionByName(spark.readStream.table("broken_crm_rows"))


@dp.materialized_view(name=f"{ops}.quarantine_status", comment="Which broken rows were corrected, and how long it took")
def quarantine_status():
    """A broken row counts as corrected when a good row for the same record arrives on the same day or later."""
    good_days = (
        spark.read.table("good_rows")
        .select("feed", F.explode("match_keys").alias("match_key"), F.col("delivered_on").alias("good_on"))
        .groupBy("feed", "match_key").agg(F.collect_set("good_on").alias("good_days"))
    )
    return (
        spark.read.table(f"{ops}.quarantine")
        .join(good_days, ["feed", "match_key"], "left")
        .withColumn("corrected_on", F.expr("array_min(filter(good_days, day -> day >= delivered_on))"))
        .withColumn("days_to_correct", F.datediff("corrected_on", "delivered_on"))
        .withColumn("status", F.when(F.col("corrected_on").isNull(), "Waiting").otherwise("Corrected"))
        .select("feed", "record_id", "problems", "status", "delivered_on", "corrected_on", "days_to_correct",
                "received_row", "source_file")
    )


# ---- 2. Did every file arrive whole? -----------------------------------------

CONTROL = "business_date STRING, files ARRAY<STRUCT<path STRING, feed STRING, row_count BIGINT, amount_total BIGINT>>"


def received_files(feed, has_amount):
    amount = F.expr("sum(try_cast(amount AS BIGINT))") if has_amount else F.lit(None).cast("bigint")
    return (
        spark.read.table(f"{bronze}.{feed}")
        .groupBy(F.regexp_extract("_source_file", r"/files/(.+)$", 1).alias("path"))
        .agg(F.count("*").alias("rows_received"), amount.alias("amount_received"))
    )


@dp.materialized_view(name=f"{ops}.file_check", comment="Each file compared with what its source says it sent")
def file_check():
    promised = (
        spark.read.table(f"{bronze}.control")
        .select(F.explode(F.from_json("value", CONTROL)["files"]).alias("f"))
        .select("f.path", F.col("f.row_count").alias("rows_promised"), F.col("f.amount_total").alias("amount_promised"))
    )
    received = reduce(lambda a, b: a.unionByName(b), [
        received_files("crm_events", False), received_files("crm_rereads", False), received_files("price_list", False),
        received_files("invoices", True), received_files("credit_notes", True), received_files("payments", True)])
    # The full join also shows a file that only one side knows about.
    return (
        promised.join(received, "path", "full")
        .select(
            F.split("path", "/")[0].alias("feed"), "path",
            F.to_date(F.regexp_extract("path", r"(\d{4}-\d{2}-\d{2})", 1)).alias("delivered_on"),
            "rows_promised", "rows_received", "amount_promised", "amount_received",
            (F.col("rows_promised").eqNullSafe(F.col("rows_received"))
             & (F.coalesce("amount_promised", F.lit(0)) == F.coalesce("amount_received", F.lit(0)))).alias("is_complete"))
    )


# ---- 3. Is every row accounted for? ------------------------------------------

def one_number(rows, name):
    return rows.agg(F.count("*").alias(name))


def quarantined(feed):
    return one_number(spark.read.table(f"{ops}.quarantine").where(F.col("feed") == feed), "quarantined")


def billing_balance(feed, table):
    good = spark.read.table("good_rows").where(F.col("feed") == feed)
    records = good.groupBy("record_id").agg(F.count("*").alias("copies"), F.max_by("amount", "version_at").alias("amount"))
    return (
        one_number(spark.read.table(f"{bronze}.{feed}"), "received")
        .crossJoin(spark.read.table(f"{silver}.{table}").agg(
            F.count("*").alias("loaded"), F.sum("amount").alias("amount_loaded")))
        .crossJoin(records.agg(
            F.coalesce(F.sum(F.col("copies") - 1), F.lit(0)).alias("repeats_or_older"), F.sum("amount").alias("amount_expected")))
        .crossJoin(quarantined(feed))
        .withColumn("feed", F.lit(feed))
    )


def crm_balance():
    """One event can cover several records, so this counts record changes. Silver keeps repeats here on purpose."""
    def changes(rows, line, name):
        ids = F.from_json(F.get_json_object(line, "$.ChangeEventHeader.recordIds"), "ARRAY<STRING>")
        at_least_one = F.greatest(F.coalesce(F.size(ids), F.lit(0)), F.lit(1))  # an unreadable line counts once
        return rows.agg(F.coalesce(F.sum(at_least_one), F.lit(0)).alias(name))

    empty = F.lit(None).cast("bigint")
    return (
        changes(spark.read.table(f"{bronze}.crm_events"), "value", "received")
        .crossJoin(one_number(spark.read.table(f"{silver}.crm_change").where("change_type <> 'REREAD'"), "loaded"))
        .crossJoin(changes(spark.read.table(f"{ops}.quarantine").where("feed = 'crm_events'"), "received_row", "quarantined"))
        .select("*", F.lit(0).cast("bigint").alias("repeats_or_older"), empty.alias("amount_loaded"),
                empty.alias("amount_expected"), F.lit("crm_events").alias("feed"))
    )


@dp.materialized_view(name=f"{ops}.reconciliation", comment="Received = loaded + repeats or older versions + quarantined")
def reconciliation():
    balances = [crm_balance(), billing_balance("invoices", "invoice"),
                billing_balance("credit_notes", "credit_note"), billing_balance("payments", "payment")]
    return reduce(lambda a, b: a.unionByName(b), balances).select(
        "feed", "received", "loaded", "repeats_or_older", "quarantined",
        F.expr("received - loaded - repeats_or_older - quarantined").alias("unexplained"),
        "amount_expected", "amount_loaded",
        F.expr("coalesce(amount_expected, 0) - coalesce(amount_loaded, 0)").alias("amount_difference"))


# ---- 4. Warnings -------------------------------------------------------------

@dp.materialized_view(name=f"{ops}.missing_link", comment="Good rows that name a record we do not have yet")
def missing_link():
    """Kept in Silver and only reported, because the other record may simply be late."""
    def unmatched(feed, table, key, link, target, target_key):
        known = spark.read.table(f"{silver}.{target}").select(F.col(target_key).alias("known_id")).distinct()
        return spark.read.table(f"{silver}.{table}").join(known, F.col(link) == F.col("known_id"), "left_anti").select(
            F.lit(feed).alias("feed"), F.col(key).alias("record_id"), F.lit(target).alias("missing"), F.col(link).alias("missing_id"))

    return (
        unmatched("invoices", "invoice", "invoice_id", "contract_id", "contract", "contract_id")
        .unionByName(unmatched("credit_notes", "credit_note", "credit_note_id", "invoice_id", "invoice", "invoice_id"))
        .unionByName(unmatched("payments", "payment", "payment_id", "invoice_id", "invoice", "invoice_id"))
    )
