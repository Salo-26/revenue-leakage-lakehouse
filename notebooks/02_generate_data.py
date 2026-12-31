# Databricks notebook source
# MAGIC %md
# MAGIC # 02 Generate data
# MAGIC Builds one year of source files and lands them day by day, the way real systems deliver.
# MAGIC
# MAGIC Change `land_until` to a later date and run again to let more time pass. Days already landed are skipped.

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("env", "dev")
dbutils.widgets.text("land_until", "2026-01-31")
dbutils.widgets.text("contracts", "8000")
dbutils.widgets.text("seed", "2026")

catalog = dbutils.widgets.get("catalog")
env = dbutils.widgets.get("env")

landing = f"/Volumes/{catalog}/{env}_landing/files"
answers = f"/Volumes/{catalog}/{env}_ops/answer_key"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Build the year in memory
# MAGIC The same seed always gives the same files. The fingerprint proves it.

# COMMAND ----------

import json
import os
import sys
from datetime import date

sys.path.append(os.path.abspath(".."))  # the repository root, where the generator folder is

from generator.deliveries import Dataset, check_landed
from generator.settings import Settings

settings = Settings(seed=int(dbutils.widgets.get("seed")), contracts=int(dbutils.widgets.get("contracts")))
data = Dataset(settings)

for feed, rows in sorted(data.rows.items()):
    print(f"{feed:14}{rows:>9,} rows")
print(f"{'total':14}{sum(data.rows.values()):>9,} rows")

EXPECTED = "0f92b772a477"
print("\nFingerprint:", data.fingerprint)
if settings == Settings():
    print("Matches the published data set" if data.fingerprint == EXPECTED else f"Different from {EXPECTED}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Lock the answers away
# MAGIC The answer key goes to its own volume. The pipeline never reads it. Only the scoring step in Phase 5 does.

# COMMAND ----------

spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.{env}_ops.answer_key")
data.save_answers(answers)

print("Rule  real faults  self-correcting")
for rule in ("R1", "R2", "R3", "R4", "R5", "R6", "R7"):
    print(f"{rule}    {data.planted[rule, True]:>11}  {data.planted[rule, False]:>15}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Deliver the files
# MAGIC Each day's control file is written last. If a run stops halfway, that day has no control file and is written again.

# COMMAND ----------

last_day = date.fromisoformat(dbutils.widgets.get("land_until"))
days = data.land_until(landing, last_day)

if days:
    checked, problems = check_landed(landing, days)
    print(f"Landed {len(days)} days, {days[0]} to {days[-1]}")
    print(f"Checked {checked} files against their control files. Problems: {len(problems)}")
    print("\n".join(problems))
else:
    print(f"Nothing new. Every day up to {last_day} was already landed.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Look at the hardest event
# MAGIC Here somebody removed a discount. Every other field is empty as well, although nothing else changed.
# MAGIC Only `changedFields` and `nulledFields` in the header tell you which empty value is real.

# COMMAND ----------

def first_cleared_discount():
    for day in sorted(data.files):
        for line in data.files[day].get(f"crm_events/{day}.jsonl", "").splitlines():
            event = json.loads(line)
            if "Discount_Pct__c" in event["ChangeEventHeader"]["nulledFields"]:
                return event


print(json.dumps(first_cleared_discount(), indent=2))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Look at a billing file

# COMMAND ----------

display(spark.read.option("header", True).csv(f"{landing}/invoices/2026-01-15.csv").limit(10))
