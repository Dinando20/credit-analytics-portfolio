# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Silver layer: typing, cleaning and data quality checks
# MAGIC
# MAGIC Reads the `bronze_*` tables, casts every column to its proper type and runs a set of
# MAGIC data quality (DQ) checks. Each check has one of three actions:
# MAGIC
# MAGIC | Action | Meaning |
# MAGIC |---|---|
# MAGIC | **removed** | row is dropped (e.g. exact duplicates) |
# MAGIC | **quarantined** | row is moved to a `*_quarantine` table with the reason, and kept out of the analysis |
# MAGIC | **flagged** | row stays in silver with a `dq_*` flag column, so it can be reported on |
# MAGIC
# MAGIC Every run appends one row per check to `workspace.campaign.dq_results`, which feeds the
# MAGIC data quality page of the Power BI report.

# COMMAND ----------

import datetime
import uuid

from pyspark.sql import Window
from pyspark.sql import functions as F

CATALOG = "workspace"
SCHEMA = "campaign"


def tbl(name):
    """Fully qualified table name."""
    return f"{CATALOG}.{SCHEMA}.{name}"


RUN_ID = str(uuid.uuid4())
RUN_TS = datetime.datetime.now(datetime.timezone.utc)

VALID_SEGMENTS = ["recent_borrower", "past_borrower", "prospect"]
VALID_CHANNELS = ["email", "sms"]
VALID_STATUS = ["approved", "rejected"]

# COMMAND ----------

# MAGIC %md ## DQ helpers

# COMMAND ----------

dq_log = []


def log_check(table, check, severity, action, failed_rows, total_rows, description):
    """Store the result of one DQ check; written to dq_results at the end of the notebook."""
    dq_log.append({
        "run_id": RUN_ID,
        "run_ts": RUN_TS,
        "table_name": table,
        "check_name": check,
        "description": description,
        "severity": severity,            # critical | warning
        "action": action,                # removed | quarantined | flagged
        "failed_rows": int(failed_rows),
        "total_rows": int(total_rows),
        "failed_pct": round(100.0 * failed_rows / total_rows, 4) if total_rows else 0.0,
        "status": "PASS" if failed_rows == 0 else "ISSUES",
    })
    print(f"[{'PASS' if failed_rows == 0 else 'ISSUES':6}] {table}.{check}: {failed_rows:,} of {total_rows:,} rows ({action})")


def reason_column(flags):
    """Build a comma-separated list of the DQ rules a row breaks; concat_ws skips the NULLs."""
    return F.concat_ws(", ", *[F.when(F.col(flag), F.lit(flag.replace("dq_", ""))) for flag in flags])

# COMMAND ----------

# MAGIC %md ## Customers

# COMMAND ----------

customers_typed = (
    spark.table(tbl("bronze_customers"))
    .select(
        F.col("customer_id").cast("bigint").alias("customer_id"),
        F.to_date("birth_date").alias("birth_date"),
        F.col("region"),
        F.col("segment"),
        F.col("income_band"),
        F.col("marketing_opt_out").cast("int").alias("marketing_opt_out"),
        F.to_date("opt_out_date").alias("opt_out_date"),
        F.to_date("created_at").alias("created_at"),
    )
)
total = customers_typed.count()

# Check 1: customer_id must be unique (keep the first occurrence)
w = Window.partitionBy("customer_id").orderBy("created_at")
customers_ranked = customers_typed.withColumn("_rn", F.row_number().over(w))
log_check("customers", "duplicate_customer_id", "critical", "removed",
          customers_ranked.filter("_rn > 1").count(), total,
          "customer_id appears more than once")
customers = customers_ranked.filter("_rn = 1").drop("_rn")

# Checks 2 and 3 are flags: the row is still usable
customers = (
    customers
    .withColumn("dq_invalid_segment", ~F.col("segment").isin(VALID_SEGMENTS) | F.col("segment").isNull())
    .withColumn("dq_opt_out_inconsistent",
                (F.col("marketing_opt_out") == 1) != F.col("opt_out_date").isNotNull())
)
log_check("customers", "invalid_segment", "warning", "flagged",
          customers.filter("dq_invalid_segment").count(), total,
          "segment outside the known list")
log_check("customers", "opt_out_inconsistent", "warning", "flagged",
          customers.filter("dq_opt_out_inconsistent").count(), total,
          "opt-out flag and opt-out date disagree")

customers.write.mode("overwrite").option("overwriteSchema", True).saveAsTable(tbl("silver_customers"))

# COMMAND ----------

# MAGIC %md ## Campaigns

# COMMAND ----------

campaigns = (
    spark.table(tbl("bronze_campaigns"))
    .select(
        F.col("campaign_id").cast("int").alias("campaign_id"),
        F.col("campaign_name"),
        F.col("product"),
        F.to_date("start_date").alias("start_date"),
        F.to_date("end_date").alias("end_date"),
        F.col("offer_apr").cast("decimal(5,2)").alias("offer_apr"),
    )
)
log_check("campaigns", "end_before_start", "critical", "flagged",
          campaigns.filter("end_date < start_date").count(), campaigns.count(),
          "campaign end date earlier than start date")

campaigns.write.mode("overwrite").option("overwriteSchema", True).saveAsTable(tbl("silver_campaigns"))

# COMMAND ----------

# MAGIC %md ## Contacts (most checks live here)

# COMMAND ----------

contacts_typed = (
    spark.table(tbl("bronze_contacts"))
    .select(
        F.col("contact_id").cast("bigint").alias("contact_id"),
        F.col("campaign_id").cast("int").alias("campaign_id"),
        F.col("customer_id").cast("bigint").alias("customer_id"),
        F.col("channel"),
        F.col("test_group"),
        F.col("is_sent").cast("int").alias("is_sent"),
        F.to_date("contact_date").alias("contact_date"),
        F.col("cost_eur").cast("decimal(8,4)").alias("cost_eur"),
    )
)
contacts_total = contacts_typed.count()

# Check 1: duplicates on the business key (campaign + customer + channel); keep the lowest contact_id
w = Window.partitionBy("campaign_id", "customer_id", "channel").orderBy("contact_id")
contacts_ranked = contacts_typed.withColumn("_rn", F.row_number().over(w))
duplicates_removed = contacts_ranked.filter("_rn > 1").count()
log_check("contacts", "duplicate_contact", "warning", "removed", duplicates_removed, contacts_total,
          "same customer contacted twice in the same campaign and channel")
contacts = contacts_ranked.filter("_rn = 1").drop("_rn")

# Enrich with customer and campaign attributes needed by the checks
contacts = (
    contacts
    .join(customers.select("customer_id", "marketing_opt_out", "opt_out_date",
                           F.lit(True).alias("_customer_exists")),
          "customer_id", "left")
    .join(campaigns.select("campaign_id", "start_date", "end_date"), "campaign_id", "left")
)

contacts = (
    contacts
    .withColumn("dq_missing_key",
                F.col("contact_id").isNull() | F.col("campaign_id").isNull() | F.col("customer_id").isNull())
    .withColumn("dq_orphan_customer", F.col("_customer_exists").isNull())
    .withColumn("dq_unknown_campaign", F.col("start_date").isNull())
    .withColumn("dq_date_outside_window",
                (F.col("contact_date") < F.col("start_date")) | (F.col("contact_date") > F.col("end_date")))
    .withColumn("dq_invalid_channel", ~F.col("channel").isin(VALID_CHANNELS) | F.col("channel").isNull())
    .withColumn("dq_group_inconsistent",
                ((F.col("test_group") == "control") & ((F.col("is_sent") == 1) | (F.col("cost_eur") > 0)))
                | ((F.col("test_group") == "treatment") & (F.col("is_sent") == 0)))
    # Compliance: a message was sent to a customer who had already opted out
    .withColumn("dq_opt_out_breach",
                (F.col("is_sent") == 1)
                & (F.col("marketing_opt_out") == 1)
                & (F.col("opt_out_date").isNull() | (F.col("opt_out_date") <= F.col("contact_date"))))
    .fillna(False, subset=["dq_date_outside_window", "dq_opt_out_breach", "dq_group_inconsistent"])
)

contact_checks = [
    # flag column, severity, action, description
    ("dq_missing_key", "critical", "quarantined", "contact, campaign or customer id is missing"),
    ("dq_orphan_customer", "critical", "quarantined", "customer_id not found in the customer table"),
    ("dq_unknown_campaign", "critical", "quarantined", "campaign_id not found in the campaign table"),
    ("dq_date_outside_window", "critical", "quarantined", "contact date outside the campaign send window"),
    ("dq_invalid_channel", "critical", "quarantined", "channel is not email or sms"),
    ("dq_group_inconsistent", "critical", "quarantined", "control rows sent or charged, or treatment rows not sent"),
    ("dq_opt_out_breach", "critical", "flagged", "opted-out customer was contacted (compliance)"),
]

contacts = contacts.cache()
contacts_after_dedup = contacts.count()
for flag, severity, action, description in contact_checks:
    log_check("contacts", flag.replace("dq_", ""), severity, action,
              contacts.filter(F.col(flag)).count(), contacts_after_dedup, description)

quarantine_flags = [flag for flag, _, action, _ in contact_checks if action == "quarantined"]
is_quarantined = " OR ".join(quarantine_flags)

contacts_quarantine = (
    contacts.filter(is_quarantined)
    .withColumn("dq_reason", reason_column(quarantine_flags))
    .withColumn("dq_run_id", F.lit(RUN_ID))
)
silver_contacts = (
    contacts.filter(f"NOT ({is_quarantined})")
    .select("contact_id", "campaign_id", "customer_id", "channel", "test_group",
            "is_sent", "contact_date", "cost_eur", "dq_opt_out_breach")
)

contacts_quarantine.write.mode("overwrite").option("overwriteSchema", True).saveAsTable(tbl("silver_contacts_quarantine"))
silver_contacts.write.mode("overwrite").option("overwriteSchema", True).saveAsTable(tbl("silver_contacts"))

# COMMAND ----------

# MAGIC %md ## Applications

# COMMAND ----------

applications = (
    spark.table(tbl("bronze_applications"))
    .select(
        F.col("application_id").cast("bigint").alias("application_id"),
        F.col("customer_id").cast("bigint").alias("customer_id"),
        F.to_date("application_date").alias("application_date"),
        F.col("amount_requested").cast("decimal(12,2)").alias("amount_requested"),
        F.col("application_channel"),
        F.col("status"),
    )
    .join(customers.select("customer_id", F.lit(True).alias("_customer_exists")), "customer_id", "left")
    .withColumn("dq_orphan_customer", F.col("_customer_exists").isNull())
    .withColumn("dq_invalid_amount", F.col("amount_requested").isNull() | (F.col("amount_requested") <= 0))
    .withColumn("dq_invalid_status", ~F.col("status").isin(VALID_STATUS) | F.col("status").isNull())
    .drop("_customer_exists")
    .cache()
)
apps_total = applications.count()
for flag, action, description in [
    ("dq_orphan_customer", "quarantined", "customer_id not found in the customer table"),
    ("dq_invalid_amount", "quarantined", "requested amount missing or not positive"),
    ("dq_invalid_status", "quarantined", "status is not approved or rejected"),
]:
    log_check("applications", flag.replace("dq_", ""), "critical", action,
              applications.filter(F.col(flag)).count(), apps_total, description)

apps_bad = "dq_orphan_customer OR dq_invalid_amount OR dq_invalid_status"
(applications.filter(apps_bad)
 .withColumn("dq_reason", reason_column(["dq_orphan_customer", "dq_invalid_amount", "dq_invalid_status"]))
 .write.mode("overwrite").option("overwriteSchema", True).saveAsTable(tbl("silver_applications_quarantine")))
silver_applications = applications.filter(f"NOT ({apps_bad})").drop("dq_orphan_customer", "dq_invalid_amount", "dq_invalid_status")
silver_applications.write.mode("overwrite").option("overwriteSchema", True).saveAsTable(tbl("silver_applications"))

# COMMAND ----------

# MAGIC %md ## Contracts

# COMMAND ----------

contracts = (
    spark.table(tbl("bronze_contracts"))
    .select(
        F.col("contract_id").cast("bigint").alias("contract_id"),
        F.col("application_id").cast("bigint").alias("application_id"),
        F.col("customer_id").cast("bigint").alias("customer_id"),
        F.to_date("contract_date").alias("contract_date"),
        F.col("amount_financed").cast("decimal(12,2)").alias("amount_financed"),
        F.col("term_months").cast("int").alias("term_months"),
        F.col("apr").cast("decimal(5,2)").alias("apr"),
    )
    .join(silver_applications.select("application_id", "application_date", "amount_requested", "status"),
          "application_id", "left")
    .withColumn("dq_application_not_approved", F.col("status").isNull() | (F.col("status") != "approved"))
    .withColumn("dq_contract_before_application",
                F.coalesce(F.col("contract_date") < F.col("application_date"), F.lit(False)))
    .withColumn("dq_financed_above_requested",
                F.coalesce(F.col("amount_financed") > F.col("amount_requested"), F.lit(False)))
    .cache()
)
contracts_total = contracts.count()
for flag, severity, action, description in [
    ("dq_application_not_approved", "critical", "quarantined", "no matching approved application"),
    ("dq_contract_before_application", "critical", "quarantined", "contract signed before the application date"),
    ("dq_financed_above_requested", "warning", "flagged", "financed amount above the requested amount"),
]:
    log_check("contracts", flag.replace("dq_", ""), severity, action,
              contracts.filter(F.col(flag)).count(), contracts_total, description)

contracts_bad = "dq_application_not_approved OR dq_contract_before_application"
(contracts.filter(contracts_bad)
 .withColumn("dq_reason", reason_column(["dq_application_not_approved", "dq_contract_before_application"]))
 .write.mode("overwrite").option("overwriteSchema", True).saveAsTable(tbl("silver_contracts_quarantine")))
(contracts.filter(f"NOT ({contracts_bad})")
 .select("contract_id", "application_id", "customer_id", "contract_date",
         "amount_financed", "term_months", "apr", "dq_financed_above_requested")
 .write.mode("overwrite").option("overwriteSchema", True).saveAsTable(tbl("silver_contracts")))

# COMMAND ----------

# MAGIC %md ## Write the DQ results of this run

# COMMAND ----------

dq_schema = """run_id string, run_ts timestamp, table_name string, check_name string, description string,
               severity string, action string, failed_rows long, total_rows long, failed_pct double, status string"""
dq_results = spark.createDataFrame(dq_log, dq_schema)

# Append: dq_results keeps the history of every run
dq_results.write.mode("append").saveAsTable(tbl("dq_results"))
display(dq_results.orderBy("table_name", "check_name"))

# COMMAND ----------

# MAGIC %md ## Reconciliation: every bronze contact is accounted for

# COMMAND ----------

silver_rows = spark.table(tbl("silver_contacts")).count()
quarantine_rows = spark.table(tbl("silver_contacts_quarantine")).count()
print(f"bronze {contacts_total:,} = silver {silver_rows:,} + quarantine {quarantine_rows:,} + duplicates removed {duplicates_removed:,}")
assert contacts_total == silver_rows + quarantine_rows + duplicates_removed, "Contacts do not reconcile between bronze and silver"
