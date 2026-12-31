"""Feature check: do partial updates work together with full history (SCD Type 2)?

Run this as a Lakeflow ETL pipeline, not as a notebook.
Set the default catalog to `workspace` and the default schema to `dev_ops`.
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.temporary_view()
def partial_update_source():
    return spark.readStream.table("partial_update_events")


dp.create_streaming_table("partial_update_history")

dp.create_auto_cdc_flow(
    target="partial_update_history",
    source="partial_update_source",
    keys=["contract_id"],
    # Order by when the change was made, not by when it arrived.
    sequence_by=F.struct("commit_ts", "commit_no", "seq_no"),
    apply_as_deletes=F.expr("op = 'DELETE'"),
    # Write only the fields named in this column. An empty value in a named field clears it.
    columns_to_update="changed_fields",
    except_column_list=["op", "commit_ts", "commit_no", "seq_no", "changed_fields"],
    stored_as_scd_type=2,
)
