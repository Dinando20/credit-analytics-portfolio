# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Ingest raw CSV files into bronze tables
# MAGIC
# MAGIC Loads every CSV from the `raw` volume into a `bronze_*` Delta table **as it arrives**:
# MAGIC all columns kept as strings (no type casting, no cleaning), plus two audit columns.
# MAGIC Typing, cleaning and data quality checks happen in the silver layer (`02_silver_dq`).
# MAGIC
# MAGIC | Source file | Target table |
# MAGIC |---|---|
# MAGIC | `customers.csv` | `workspace.campaign.bronze_customers` |
# MAGIC | `campaigns.csv` | `workspace.campaign.bronze_campaigns` |
# MAGIC | `contacts.csv` | `workspace.campaign.bronze_contacts` |
# MAGIC | `applications.csv` | `workspace.campaign.bronze_applications` |
# MAGIC | `contracts.csv` | `workspace.campaign.bronze_contracts` |

# COMMAND ----------

from pyspark.sql import functions as F

CATALOG = "workspace"
SCHEMA = "campaign"
RAW_PATH = f"/Volumes/{CATALOG}/{SCHEMA}/raw"
SOURCES = ["customers", "campaigns", "contacts", "applications", "contracts"]

# COMMAND ----------

# MAGIC %md ## Load each file into its bronze table

# COMMAND ----------

def read_raw_csv(name):
    """Read a raw CSV with every column as string, so nothing is lost or coerced at ingestion."""
    return (
        spark.read
        .option("header", True)
        .option("inferSchema", False)
        .csv(f"{RAW_PATH}/{name}.csv")
    )


for name in SOURCES:
    target = f"{CATALOG}.{SCHEMA}.bronze_{name}"
    df = (
        read_raw_csv(name)
        .withColumn("_source_file", F.col("_metadata.file_path"))   # lineage: which file each row came from
        .withColumn("_ingested_at", F.current_timestamp())          # audit: when the row was loaded
    )
    # Full reload: the generator rewrites the files on every run
    (df.write
       .mode("overwrite")
       .option("overwriteSchema", True)
       .saveAsTable(target))
    print(f"Loaded {target}")

# COMMAND ----------

# MAGIC %md ## Reconciliation: row counts in the file vs the table

# COMMAND ----------

results = []
for name in SOURCES:
    file_rows = read_raw_csv(name).count()
    table_rows = spark.table(f"{CATALOG}.{SCHEMA}.bronze_{name}").count()
    results.append((name, file_rows, table_rows, "OK" if file_rows == table_rows else "MISMATCH"))

reconciliation = spark.createDataFrame(results, "source string, file_rows long, table_rows long, status string")
display(reconciliation)

# Stop the run if any table does not match its file (useful once this runs as a scheduled job)
mismatches = [r for r in results if r[3] != "OK"]
assert not mismatches, f"Row count mismatch in: {[m[0] for m in mismatches]}"

# COMMAND ----------

# MAGIC %md ## Quick look at the bronze tables

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM workspace.campaign.bronze_contacts LIMIT 10
