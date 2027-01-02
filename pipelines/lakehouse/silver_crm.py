"""Silver, CRM part: turn change events into correct accounts, deals and contracts.

Three things make these events hard:
- An update carries values only for the fields that changed. The rest are empty.
- Events arrive late, out of order and sometimes twice.
- A gap event says that a record changed, but not how. A full re-read follows later.
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F

catalog = spark.conf.get("leakage.catalog", "workspace")
env = spark.conf.get("leakage.env", "dev")
bronze = f"{catalog}.{env}_bronze"
silver = f"{catalog}.{env}_silver"
ops = f"{catalog}.{env}_ops"

HEADER = """entityName STRING, recordIds ARRAY<STRING>, changeType STRING, transactionKey STRING,
    sequenceNumber INT, commitTimestamp BIGINT, commitNumber BIGINT, changedFields ARRAY<STRING>"""

# Every CRM field this project uses. A field that is not listed here is ignored, so a new one cannot break Silver.
FIELDS = {
    "Name": "STRING", "Industry": "STRING", "Phone": "STRING", "BillingCity": "STRING", "Region__c": "STRING",
    "AccountId": "STRING", "StageName": "STRING", "Amount": "BIGINT", "CloseDate": "DATE",
    "ContractNumber": "STRING", "Opportunity__c": "STRING", "Status": "STRING", "StartDate": "DATE",
    "End_Date__c": "DATE", "Plan_Code__c": "STRING", "Seats__c": "INT", "Monthly_Price__c": "BIGINT",
    "Discount_Pct__c": "INT", "Description": "STRING", "LastModifiedDate": "TIMESTAMP",
}
FIELD_LIST = ", ".join(f"{name} {kind}" for name, kind in FIELDS.items())


# ---- 1. One row per record and change ---------------------------------------

# A line that fails its test would vanish without a trace or stop the run, so it goes to quarantine.
EVENT = f"ChangeEventHeader STRUCT<{HEADER}>, {FIELD_LIST}"
REREAD = f"entityName STRING, recordId STRING, record STRUCT<{FIELD_LIST}>"
READABLE_EVENT = """parsed.ChangeEventHeader.entityName IS NOT NULL AND parsed.ChangeEventHeader.commitTimestamp IS NOT NULL
    AND coalesce(size(parsed.ChangeEventHeader.recordIds), 0) > 0"""
READABLE_REREAD = "parsed.entityName IS NOT NULL AND parsed.recordId IS NOT NULL AND parsed.record.LastModifiedDate IS NOT NULL"


def parsed_events():
    header = "e.ChangeEventHeader"
    return (
        spark.readStream.table(f"{bronze}.crm_events")
        .select(F.from_json("value", EVENT).alias("parsed"), "_delivered_on")
        .where(READABLE_EVENT)
        .select(F.col("parsed").alias("e"), "_delivered_on")
        .select(
            F.col(f"{header}.entityName").alias("entity"),
            F.explode(f"{header}.recordIds").alias("record_id"),  # one event can cover several records
            F.col(f"{header}.changeType").alias("change_type"),
            F.timestamp_millis(f"{header}.commitTimestamp").alias("commit_at"),
            F.col(f"{header}.commitNumber").alias("commit_number"),
            F.col(f"{header}.sequenceNumber").alias("position"),
            F.col(f"{header}.transactionKey").alias("transaction_key"),
            F.col(f"{header}.changedFields").alias("changed_fields"),
            F.struct(*[F.col(f"e.{name}") for name in FIELDS]).alias("record"),
            F.col("_delivered_on").alias("delivered_on"),
        )
    )


def parsed_rereads():
    """A re-read holds the full record. It takes the time of the change that the gap event left out."""
    return (
        spark.readStream.table(f"{bronze}.crm_rereads")
        .select(F.from_json("value", REREAD).alias("parsed"), "_delivered_on")
        .where(READABLE_REREAD)
        .select(F.col("parsed").alias("r"), "_delivered_on")
        .select(
            F.col("r.entityName").alias("entity"),
            F.col("r.recordId").alias("record_id"),
            F.lit("REREAD").alias("change_type"),
            F.col("r.record.LastModifiedDate").alias("commit_at"),
            F.lit(0).cast("bigint").alias("commit_number"),
            F.lit(0).alias("position"),
            F.lit(None).cast("string").alias("transaction_key"),
            F.array().cast("array<string>").alias("changed_fields"),
            F.col("r.record").alias("record"),
            F.col("_delivered_on").alias("delivered_on"),
        )
    )


@dp.table(name=f"{silver}.crm_change", comment="Every CRM change, one row per record", table_properties={"quality": "silver"})
def crm_change():
    return parsed_events().unionByName(parsed_rereads())


def quarantine_unreadable(feed, schema, readable):
    @dp.append_flow(target=f"{ops}.quarantine", name=f"quarantine_{feed}")
    def broken():
        empty = F.lit(None).cast("string")
        return (
            spark.readStream.table(f"{bronze}.{feed}")
            .withColumn("parsed", F.from_json("value", schema))
            .where(f"NOT ({readable})")
            .select(
                F.lit(feed).alias("feed"), empty.alias("record_id"),
                F.array(F.lit("line is not a readable CRM record")).alias("problems"),
                F.col("value").alias("received_row"), empty.alias("match_key"),
                F.col("_source_file").alias("source_file"), F.col("_delivered_on").alias("delivered_on"),
                F.col("_loaded_at").alias("loaded_at"))
        )


quarantine_unreadable("crm_events", EVENT, READABLE_EVENT)
quarantine_unreadable("crm_rereads", REREAD, READABLE_REREAD)


# ---- 2. Apply the changes ----------------------------------------------------

def track(entity, table, key, columns, scd_type, comment):
    """Keep one table in step with one kind of CRM record. columns maps our names to CRM field names."""
    full_record = F.col("change_type").isin("CREATE", "UNDELETE", "REREAD")
    update = F.col("change_type") == "UPDATE"

    # Salesforce fills changedFields for updates only. For a full record, every column counts as changed.
    changed_columns = F.array_compact(F.array(
        F.when(full_record, F.lit(key)),
        *[F.when(full_record | (update & F.array_contains("changed_fields", field)), F.lit(name))
          for name, field in columns.items()],
    ))

    @dp.temporary_view(name=f"{table}_changes")
    def changes():
        return (
            spark.readStream.table(f"{silver}.crm_change")
            .where((F.col("entity") == entity) & ~F.col("change_type").startswith("GAP_"))
            .select(
                F.col("record_id").alias(key),
                *[F.col(f"record.{field}").alias(name) for name, field in columns.items()],
                "change_type", "commit_at", "commit_number", "position",
                changed_columns.alias("changed_columns"),
            )
            # Skip an edit that touches only fields we do not keep.
            .where("change_type = 'DELETE' OR size(changed_columns) > 0")
        )

    dp.create_streaming_table(
        name=f"{silver}.{table}",
        comment=comment,
        table_properties={
            "quality": "silver",
            # Remember deletes for 15 days, so an older edit that arrives late cannot bring a record back.
            "pipelines.cdc.tombstoneGCThresholdInSeconds": str(15 * 24 * 60 * 60),
        },
    )
    dp.create_auto_cdc_flow(
        target=f"{silver}.{table}",
        source=f"{table}_changes",
        keys=[key],
        # The time of the change, then the commit, then the place inside the transaction.
        sequence_by=F.struct("commit_at", "commit_number", "position"),
        apply_as_deletes=F.expr("change_type = 'DELETE'"),
        columns_to_update="changed_columns",
        except_column_list=["change_type", "commit_at", "commit_number", "position", "changed_columns"],
        stored_as_scd_type=scd_type,
    )


ACCOUNT = {"account_name": "Name", "industry": "Industry", "phone": "Phone", "city": "BillingCity", "region": "Region__c"}
DEAL = {"deal_name": "Name", "account_id": "AccountId", "stage": "StageName", "amount": "Amount", "close_date": "CloseDate"}
CONTRACT = {
    "contract_number": "ContractNumber", "account_id": "AccountId", "deal_id": "Opportunity__c", "status": "Status",
    "start_date": "StartDate", "end_date": "End_Date__c", "plan_code": "Plan_Code__c", "seats": "Seats__c",
    "monthly_price": "Monthly_Price__c", "discount_pct": "Discount_Pct__c", "description": "Description",
}

# An old phone number changes no invoice, so accounts and deals keep only the latest values (Type 1).
track("Account", "account", "account_id", ACCOUNT, 1, "Customers, latest values")
track("Opportunity", "deal", "deal_id", DEAL, 1, "Sales deals, latest values")

# March's invoice must be judged by March's price, so contracts keep every version (Type 2).
track("Contract", "contract_scd2", "contract_id", CONTRACT, 2, "Contract versions as AUTO CDC writes them")


# ---- 3. Tables that people read ----------------------------------------------

@dp.materialized_view(name=f"{silver}.contract", comment="Contract history with plain start and end times")
def contract():
    return (
        spark.read.table(f"{silver}.contract_scd2")
        .select(
            "contract_id", *CONTRACT,
            F.col("__START_AT.commit_at").alias("valid_from"),
            F.col("__END_AT.commit_at").alias("valid_to"),
            F.col("__END_AT").isNull().alias("is_current"),
        )
        # Two edits in one transaction leave a version that lasted no time at all.
        .where("valid_to IS NULL OR valid_to > valid_from")
    )


@dp.materialized_view(name=f"{silver}.crm_gap", comment="Changes that arrived without details, and whether the full record followed")
def crm_gap():
    changes = spark.read.table(f"{silver}.crm_change")
    gaps = changes.where(F.col("change_type").startswith("GAP_")).select(
        "entity", "record_id", F.col("commit_at").alias("changed_at"), F.col("delivered_on").alias("gap_delivered_on"))
    rereads = changes.where("change_type = 'REREAD'").select(
        "record_id", F.col("commit_at").alias("changed_at"), F.col("delivered_on").alias("reread_delivered_on"))
    return gaps.join(rereads, ["record_id", "changed_at"], "left").distinct().withColumn(
        "is_resolved", F.col("reread_delivered_on").isNotNull())
