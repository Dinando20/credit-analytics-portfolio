# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Ingest raw CSV files into bronze tables
# MAGIC
# MAGIC Loads every CSV from the `raw` volume into a `bronze_*` Delta table **as it arrives**:
# MAGIC all columns kept as text (no type casting, no cleaning), plus two audit columns.
# MAGIC Typing, cleaning and data quality checks happen in the silver layer (`02_silver_dq`).
# MAGIC
# MAGIC The data is small (about 120k rows), so the work is done in **pandas**;
# MAGIC Spark is only used to save each DataFrame as a table in Unity Catalog.
# MAGIC
# MAGIC | Source file | Target table |
# MAGIC |---|---|
# MAGIC | `customers.csv` | `workspace.campaign.bronze_customers` |
# MAGIC | `campaigns.csv` | `workspace.campaign.bronze_campaigns` |
# MAGIC | `contacts.csv` | `workspace.campaign.bronze_contacts` |
# MAGIC | `applications.csv` | `workspace.campaign.bronze_applications` |
# MAGIC | `contracts.csv` | `workspace.campaign.bronze_contracts` |

# COMMAND ----------

import pandas as pd

CATALOG = "workspace"
SCHEMA = "campaign"
RAW_PATH = f"/Volumes/{CATALOG}/{SCHEMA}/raw"
SOURCES = ["customers", "campaigns", "contacts", "applications", "contracts"]


def tbl(name):
    """Fully qualified table name."""
    return f"{CATALOG}.{SCHEMA}.{name}"


def save_table(df, name):
    """Save a pandas DataFrame as a Delta table, replacing the previous version."""
    (spark.createDataFrame(df)
          .write.mode("overwrite")
          .option("overwriteSchema", True)
          .saveAsTable(tbl(name)))

# COMMAND ----------

# MAGIC %md ## Load each file into its bronze table

# COMMAND ----------

def read_raw_csv(name):
    """Read a raw CSV with every column as text, so nothing is lost or converted at ingestion.
    keep_default_na=False keeps empty cells as empty strings instead of NaN."""
    return pd.read_csv(f"{RAW_PATH}/{name}.csv", dtype=str, keep_default_na=False)


load_time = pd.Timestamp.now(tz="UTC")
row_counts = {}

for name in SOURCES:
    df = read_raw_csv(name)
    df["_source_file"] = f"{RAW_PATH}/{name}.csv"   # lineage: which file each row came from
    df["_ingested_at"] = load_time                  # audit: when the row was loaded
    save_table(df, f"bronze_{name}")
    row_counts[name] = len(df)
    print(f"Loaded {tbl('bronze_' + name)}: {len(df):,} rows")

# COMMAND ----------

# MAGIC %md ## Reconciliation: row counts in the file vs the table

# COMMAND ----------

results = []
for name in SOURCES:
    table_rows = spark.table(tbl(f"bronze_{name}")).count()
    results.append({
        "source": name,
        "file_rows": row_counts[name],
        "table_rows": table_rows,
        "status": "OK" if row_counts[name] == table_rows else "MISMATCH",
    })

reconciliation = pd.DataFrame(results)
display(reconciliation)

# Stop the run if any table does not match its file (useful once this runs as a scheduled job)
mismatches = reconciliation[reconciliation["status"] != "OK"]
assert mismatches.empty, f"Row count mismatch in: {list(mismatches['source'])}"

# COMMAND ----------

# MAGIC %md ## Quick look at the bronze tables

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM workspace.campaign.bronze_contacts LIMIT 10
