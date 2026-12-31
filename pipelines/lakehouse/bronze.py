"""Bronze: keep every received row exactly as it arrived.

Nothing is fixed, filtered or converted here. If a later rule turns out to be wrong,
Silver can be rebuilt from these tables without asking the source to send anything again.
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F

# The defaults suit the free workspace. Production would set these in the pipeline settings.
catalog = spark.conf.get("leakage.catalog", "workspace")
env = spark.conf.get("leakage.env", "dev")
landing = f"/Volumes/{catalog}/{env}_landing/files"


def bronze_table(feed, file_format, comment, options=None, schema=None):
    """Define one streaming table that picks up new files from one landing folder."""

    @dp.table(name=f"{catalog}.{env}_bronze.{feed}", comment=comment, table_properties={"quality": "bronze"})
    def load():
        reader = (
            spark.readStream.format("cloudFiles")  # Auto Loader: reads each file once
            .option("cloudFiles.format", file_format)
            .options(**(options or {}))
        )
        if schema:
            reader = reader.schema(schema)
        return (
            reader.load(f"{landing}/{feed}")
            .select(
                "*",
                F.col("_metadata.file_path").alias("_source_file"),
                F.to_date(F.regexp_extract("_metadata.file_path", r"(\d{4}-\d{2}-\d{2})", 1)).alias("_delivered_on"),
                F.current_timestamp().alias("_loaded_at"),
            )
        )


# Nested events are kept as one line of text. Silver parses them with a fixed schema,
# so a new Salesforce field can never stop the load. The schema is given here because
# crm_rereads can stay empty for weeks, and Auto Loader cannot work one out from no files.
LINE = "value STRING"
bronze_table("crm_events", "text", "Salesforce-style change events, one JSON document per row", schema=LINE)
bronze_table("crm_rereads", "text", "Full CRM records fetched again after a gap event", schema=LINE)
bronze_table("control", "text", "What the source says it delivered each day", schema=LINE)

# Flat feeds get one text column per field. A new column in the files is added to the table.
bronze_table("payments", "json", "Payment, refund and failed payment messages")
bronze_table("invoices", "csv", "New and corrected invoice rows", {"header": "true"})
bronze_table("credit_notes", "csv", "Credit notes with free-text reasons", {"header": "true"})
bronze_table("price_list", "csv", "Weekly full copy of the price list", {"header": "true"})
