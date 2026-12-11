# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Silver layer: typing, cleaning and data quality checks
# MAGIC
# MAGIC Reads the `bronze_*` tables, converts every column to its proper type and runs a set of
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
# MAGIC
# MAGIC The work is done in **pandas**; Spark only reads and saves the tables.

# COMMAND ----------

import uuid

import pandas as pd
import pyarrow as pa
from pyspark.sql import functions as F
from pyspark.sql.pandas.types import from_arrow_schema

CATALOG = "workspace"
SCHEMA = "campaign"

RUN_ID = str(uuid.uuid4())
RUN_TS = pd.Timestamp.now(tz="UTC")

VALID_SEGMENTS = ["recent_borrower", "past_borrower", "prospect"]
VALID_CHANNELS = ["email", "sms"]
VALID_STATUS = ["approved", "rejected"]


def tbl(name):
    """Fully qualified table name."""
    return f"{CATALOG}.{SCHEMA}.{name}"


def read_table(name):
    """Read a Unity Catalog table into pandas."""
    return spark.table(tbl(name)).toPandas()


def spark_schema(df):
    """Spark schema built from the pandas column types.
    Needed for empty DataFrames (e.g. a quarantine table with no rows), where Spark has no values to infer types from."""
    typed = df.astype({col: "string" for col in df.columns if df[col].dtype == object})
    return from_arrow_schema(pa.Schema.from_pandas(typed, preserve_index=False))


def save_table(df, name, date_columns=()):
    """Save a pandas DataFrame as a Delta table, replacing the previous version.
    Date columns are stored as dates (pandas keeps them as timestamps); missing dates become NULL.
    An empty DataFrame still replaces the table, so an old quarantine never lingers."""
    if df.empty:
        sdf = spark.createDataFrame([], spark_schema(df))
    else:
        sdf = spark.createDataFrame(df)
    for col in date_columns:
        sdf = sdf.withColumn(col, F.to_date(col))
    (sdf.write.mode("overwrite")
        .option("overwriteSchema", True)
        .saveAsTable(tbl(name)))

# COMMAND ----------

# MAGIC %md ## Type conversion and DQ helpers

# COMMAND ----------

def to_int(s):
    """Text to whole number; empty or invalid values become missing."""
    return pd.to_numeric(s, errors="coerce").astype("Int64")


def to_number(s):
    """Text to decimal number; empty or invalid values become missing."""
    return pd.to_numeric(s, errors="coerce")


def to_date(s):
    """Text to date; empty or invalid values become missing (NaT)."""
    return pd.to_datetime(s, errors="coerce")


dq_log = []


def log_check(table, check, severity, action, failed_rows, total_rows, description):
    """Store the result of one DQ check; written to dq_results at the end of the notebook."""
    failed_rows, total_rows = int(failed_rows), int(total_rows)
    status = "PASS" if failed_rows == 0 else "ISSUES"
    dq_log.append({
        "run_id": RUN_ID,
        "run_ts": RUN_TS,
        "table_name": table,
        "check_name": check,
        "description": description,
        "severity": severity,            # critical | warning
        "action": action,                # removed | quarantined | flagged
        "failed_rows": failed_rows,
        "total_rows": total_rows,
        "failed_pct": round(100.0 * failed_rows / total_rows, 4) if total_rows else 0.0,
        "status": status,
    })
    print(f"[{status:6}] {table}.{check}: {failed_rows:,} of {total_rows:,} rows ({action})")


def reason_column(df, flags):
    """List the DQ rules each row breaks, e.g. 'orphan_customer, date_outside_window'.
    Built row by row so it also works when df has no rows."""
    reasons = [
        ", ".join(flag.replace("dq_", "") for flag, is_broken in zip(flags, row) if is_broken)
        for row in df[flags].itertuples(index=False)
    ]
    return pd.Series(reasons, index=df.index, dtype=object)

# COMMAND ----------

# MAGIC %md ## Customers

# COMMAND ----------

raw = read_table("bronze_customers")
customers = pd.DataFrame({
    "customer_id": to_int(raw["customer_id"]),
    "birth_date": to_date(raw["birth_date"]),
    "region": raw["region"],
    "segment": raw["segment"],
    "income_band": raw["income_band"],
    "marketing_opt_out": to_int(raw["marketing_opt_out"]),
    "opt_out_date": to_date(raw["opt_out_date"]),
    "created_at": to_date(raw["created_at"]),
})
total = len(customers)

# Check 1: customer_id must be unique (keep the oldest record)
customers = customers.sort_values("created_at")
is_duplicate = customers.duplicated("customer_id", keep="first")
log_check("customers", "duplicate_customer_id", "critical", "removed", is_duplicate.sum(), total,
          "customer_id appears more than once")
customers = customers[~is_duplicate]

# Checks 2 and 3 are flags: the row is still usable
customers["dq_invalid_segment"] = ~customers["segment"].isin(VALID_SEGMENTS)
customers["dq_opt_out_inconsistent"] = (customers["marketing_opt_out"] == 1) != customers["opt_out_date"].notna()
log_check("customers", "invalid_segment", "warning", "flagged",
          customers["dq_invalid_segment"].sum(), total, "segment outside the known list")
log_check("customers", "opt_out_inconsistent", "warning", "flagged",
          customers["dq_opt_out_inconsistent"].sum(), total, "opt-out flag and opt-out date disagree")

save_table(customers, "silver_customers", date_columns=["birth_date", "opt_out_date", "created_at"])

# COMMAND ----------

# MAGIC %md ## Campaigns

# COMMAND ----------

raw = read_table("bronze_campaigns")
campaigns = pd.DataFrame({
    "campaign_id": to_int(raw["campaign_id"]),
    "campaign_name": raw["campaign_name"],
    "product": raw["product"],
    "start_date": to_date(raw["start_date"]),
    "end_date": to_date(raw["end_date"]),
    "offer_apr": to_number(raw["offer_apr"]),
})
log_check("campaigns", "end_before_start", "critical", "flagged",
          (campaigns["end_date"] < campaigns["start_date"]).sum(), len(campaigns),
          "campaign end date earlier than start date")

save_table(campaigns, "silver_campaigns", date_columns=["start_date", "end_date"])

# COMMAND ----------

# MAGIC %md ## Contacts (most checks live here)

# COMMAND ----------

raw = read_table("bronze_contacts")
contacts = pd.DataFrame({
    "contact_id": to_int(raw["contact_id"]),
    "campaign_id": to_int(raw["campaign_id"]),
    "customer_id": to_int(raw["customer_id"]),
    "channel": raw["channel"],
    "test_group": raw["test_group"],
    "is_sent": to_int(raw["is_sent"]),
    "contact_date": to_date(raw["contact_date"]),
    "cost_eur": to_number(raw["cost_eur"]),
})
contacts_total = len(contacts)

# Check 1: duplicates on the business key (campaign + customer + channel).
# Keep the lowest contact_id; if two copies disagree, the earliest contact_date wins (a fixed, repeatable rule)
contacts = contacts.sort_values(["contact_id", "contact_date"], kind="stable")
is_duplicate = contacts.duplicated(["campaign_id", "customer_id", "channel"], keep="first")
duplicates_removed = int(is_duplicate.sum())
log_check("contacts", "duplicate_contact", "warning", "removed", duplicates_removed, contacts_total,
          "same customer contacted twice in the same campaign and channel")
contacts = contacts[~is_duplicate]

# Add the customer and campaign attributes the checks need.
# indicator=True adds a _merge column that says whether a match was found.
contacts = contacts.merge(
    customers[["customer_id", "marketing_opt_out", "opt_out_date"]],
    on="customer_id", how="left", indicator="_customer_match")
contacts = contacts.merge(
    campaigns[["campaign_id", "start_date", "end_date"]],
    on="campaign_id", how="left", indicator="_campaign_match")

contacts["dq_missing_key"] = contacts[["contact_id", "campaign_id", "customer_id"]].isna().any(axis=1)
contacts["dq_orphan_customer"] = contacts["_customer_match"] == "left_only"
contacts["dq_unknown_campaign"] = contacts["_campaign_match"] == "left_only"
contacts["dq_date_outside_window"] = ((contacts["contact_date"] < contacts["start_date"])
                                      | (contacts["contact_date"] > contacts["end_date"]))
contacts["dq_invalid_channel"] = ~contacts["channel"].isin(VALID_CHANNELS)
contacts["dq_group_inconsistent"] = (
    ((contacts["test_group"] == "control") & ((contacts["is_sent"] == 1) | (contacts["cost_eur"] > 0)))
    | ((contacts["test_group"] == "treatment") & (contacts["is_sent"] == 0))
).fillna(False)
# Compliance: a message was sent to a customer who had already opted out
contacts["dq_opt_out_breach"] = (
    (contacts["is_sent"] == 1)
    & (contacts["marketing_opt_out"] == 1)
    & (contacts["opt_out_date"].isna() | (contacts["opt_out_date"] <= contacts["contact_date"]))
).fillna(False).astype(bool)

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

contacts_after_dedup = len(contacts)
for flag, severity, action, description in contact_checks:
    log_check("contacts", flag.replace("dq_", ""), severity, action,
              contacts[flag].sum(), contacts_after_dedup, description)

quarantine_flags = [flag for flag, _, action, _ in contact_checks if action == "quarantined"]
is_quarantined = contacts[quarantine_flags].any(axis=1)

contacts_quarantine = contacts[is_quarantined].drop(columns=["_customer_match", "_campaign_match"])
contacts_quarantine["dq_reason"] = reason_column(contacts_quarantine, quarantine_flags)
contacts_quarantine["dq_run_id"] = RUN_ID

silver_contacts = contacts.loc[~is_quarantined, [
    "contact_id", "campaign_id", "customer_id", "channel", "test_group",
    "is_sent", "contact_date", "cost_eur", "dq_opt_out_breach"]]

save_table(contacts_quarantine, "silver_contacts_quarantine",
           date_columns=["contact_date", "opt_out_date", "start_date", "end_date"])
save_table(silver_contacts, "silver_contacts", date_columns=["contact_date"])

# COMMAND ----------

# MAGIC %md ## Applications

# COMMAND ----------

raw = read_table("bronze_applications")
applications = pd.DataFrame({
    "application_id": to_int(raw["application_id"]),
    "customer_id": to_int(raw["customer_id"]),
    "application_date": to_date(raw["application_date"]),
    "amount_requested": to_number(raw["amount_requested"]),
    "application_channel": raw["application_channel"],
    "status": raw["status"],
})
applications["dq_orphan_customer"] = ~applications["customer_id"].isin(customers["customer_id"])
applications["dq_invalid_amount"] = ~(applications["amount_requested"] > 0)   # also catches missing amounts
applications["dq_invalid_status"] = ~applications["status"].isin(VALID_STATUS)

app_flags = ["dq_orphan_customer", "dq_invalid_amount", "dq_invalid_status"]
for flag, description in zip(app_flags, [
    "customer_id not found in the customer table",
    "requested amount missing or not positive",
    "status is not approved or rejected",
]):
    log_check("applications", flag.replace("dq_", ""), "critical", "quarantined",
              applications[flag].sum(), len(applications), description)

is_bad = applications[app_flags].any(axis=1)
applications_quarantine = applications[is_bad].copy()
applications_quarantine["dq_reason"] = reason_column(applications_quarantine, app_flags)
silver_applications = applications[~is_bad].drop(columns=app_flags)

save_table(applications_quarantine, "silver_applications_quarantine", date_columns=["application_date"])
save_table(silver_applications, "silver_applications", date_columns=["application_date"])

# COMMAND ----------

# MAGIC %md ## Contracts

# COMMAND ----------

raw = read_table("bronze_contracts")
contracts = pd.DataFrame({
    "contract_id": to_int(raw["contract_id"]),
    "application_id": to_int(raw["application_id"]),
    "customer_id": to_int(raw["customer_id"]),
    "contract_date": to_date(raw["contract_date"]),
    "amount_financed": to_number(raw["amount_financed"]),
    "term_months": to_int(raw["term_months"]),
    "apr": to_number(raw["apr"]),
})
contracts = contracts.merge(
    silver_applications[["application_id", "application_date", "amount_requested", "status"]],
    on="application_id", how="left")

contracts["dq_application_not_approved"] = contracts["status"] != "approved"   # also true when no application matched
contracts["dq_contract_before_application"] = contracts["contract_date"] < contracts["application_date"]
contracts["dq_financed_above_requested"] = contracts["amount_financed"] > contracts["amount_requested"]

for flag, severity, action, description in [
    ("dq_application_not_approved", "critical", "quarantined", "no matching approved application"),
    ("dq_contract_before_application", "critical", "quarantined", "contract signed before the application date"),
    ("dq_financed_above_requested", "warning", "flagged", "financed amount above the requested amount"),
]:
    log_check("contracts", flag.replace("dq_", ""), severity, action,
              contracts[flag].sum(), len(contracts), description)

contract_flags = ["dq_application_not_approved", "dq_contract_before_application"]
is_bad = contracts[contract_flags].any(axis=1)
contracts_quarantine = contracts[is_bad].copy()
contracts_quarantine["dq_reason"] = reason_column(contracts_quarantine, contract_flags)
silver_contracts = contracts.loc[~is_bad, [
    "contract_id", "application_id", "customer_id", "contract_date",
    "amount_financed", "term_months", "apr", "dq_financed_above_requested"]]

save_table(contracts_quarantine, "silver_contracts_quarantine", date_columns=["contract_date", "application_date"])
save_table(silver_contracts, "silver_contracts", date_columns=["contract_date"])

# COMMAND ----------

# MAGIC %md ## Write the DQ results of this run

# COMMAND ----------

dq_results = pd.DataFrame(dq_log)

# Append: dq_results keeps the history of every run
spark.createDataFrame(dq_results).write.mode("append").saveAsTable(tbl("dq_results"))
display(dq_results.sort_values(["table_name", "check_name"]))

# COMMAND ----------

# MAGIC %md ## Reconciliation: every bronze contact is accounted for

# COMMAND ----------

silver_rows = len(silver_contacts)
quarantine_rows = len(contacts_quarantine)
print(f"bronze {contacts_total:,} = silver {silver_rows:,} + quarantine {quarantine_rows:,} + duplicates removed {duplicates_removed:,}")
assert contacts_total == silver_rows + quarantine_rows + duplicates_removed, "Contacts do not reconcile between bronze and silver"
