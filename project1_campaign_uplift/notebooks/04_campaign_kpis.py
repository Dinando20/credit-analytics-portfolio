# Databricks notebook source
# MAGIC %md
# MAGIC # 04 · Campaign KPIs: contacted vs holdout
# MAGIC
# MAGIC **Question:** how many contracts did the campaign actually add, and at what cost?
# MAGIC
# MAGIC Part of the people we contact would have applied anyway. The holdout (control) group tells us how many:
# MAGIC they were selected for the campaign but never contacted. So the campaign's real effect is the
# MAGIC **difference** between the contacted group and the holdout group.
# MAGIC
# MAGIC | KPI | Formula |
# MAGIC |---|---|
# MAGIC | Contract rate | contracts / contacts |
# MAGIC | Difference vs holdout (pp) | contract rate contacted − contract rate holdout |
# MAGIC | Incremental contracts | difference × contacts in the contacted group |
# MAGIC | Cost per incremental contract | sending cost / incremental contracts |
# MAGIC | Incremental margin | incremental contracts × average margin per contract |
# MAGIC | ROI | (incremental margin − sending cost) / sending cost |
# MAGIC
# MAGIC Notes: cost = sending cost only (email €0.01, SMS €0.06). Margin = 4% of the financed amount (simplified).
# MAGIC All data is synthetic. The work is done in **pandas**; Spark only reads and saves the tables.
# MAGIC
# MAGIC Output tables:
# MAGIC - `gold_campaign_results`: campaign × channel × segment × group, additive counts for Power BI
# MAGIC - `gold_campaign_kpis`: channel × segment, the KPIs above plus a recommendation
# MAGIC
# MAGIC Recommendation rule:
# MAGIC - **Stop** when the contacted group gets no extra contracts (or ROI is negative)
# MAGIC - **Not proven** when the difference is below 0.5 pp: too small to trust with these group sizes
# MAGIC - **Keep and prioritise** otherwise

# COMMAND ----------

import numpy as np
import pandas as pd

CATALOG = "workspace"
SCHEMA = "campaign"

# Business rule: a difference below 0.5 pp is too small to trust with groups of this size,
# so we do not scale those combinations until a new test confirms them
MIN_DIFFERENCE_PP = 0.5


def tbl(name):
    """Fully qualified table name."""
    return f"{CATALOG}.{SCHEMA}.{name}"


def read_table(name):
    """Read a Unity Catalog table into pandas."""
    return spark.table(tbl(name)).toPandas()


def save_table(df, name):
    """Save a pandas DataFrame as a Delta table, replacing the previous version."""
    (spark.createDataFrame(df)
          .write.mode("overwrite")
          .option("overwriteSchema", True)
          .saveAsTable(tbl(name)))

# COMMAND ----------

# MAGIC %md ## Contacts with their segment and campaign month

# COMMAND ----------

contacts = (
    read_table("gold_fact_contact")
    .merge(read_table("gold_dim_customer")[["customer_id", "segment"]], on="customer_id")
    .merge(read_table("gold_dim_campaign")[["campaign_id", "campaign_month"]], on="campaign_id")
)
# Numeric columns as plain floats (Spark decimals arrive as Python Decimal objects)
for col in ["cost_eur", "expected_net_margin_eur"]:
    contacts[col] = contacts[col].astype(float)

# COMMAND ----------

# MAGIC %md ## 1. Detailed results (additive counts, used by Power BI)

# COMMAND ----------

campaign_results = (
    contacts
    .groupby(["campaign_id", "campaign_month", "channel", "segment", "test_group"], as_index=False)
    .agg(
        contacts=("contact_id", "count"),
        applications=("is_converted_application", "sum"),
        contracts=("is_converted_contract", "sum"),
        sending_cost_eur=("cost_eur", "sum"),
        margin_eur=("expected_net_margin_eur", "sum"),   # missing margins (no contract) count as 0
    )
)

save_table(campaign_results, "gold_campaign_results")

# COMMAND ----------

# MAGIC %md ## 2. KPIs by channel and segment

# COMMAND ----------

# Step 1: put the contacted and holdout figures side by side, one row per channel and segment
contacted = contacts[contacts["test_group"] == "treatment"]
holdout = contacts[contacts["test_group"] == "control"]

side_by_side = (
    contacted.groupby(["channel", "segment"])
    .agg(
        contacts_contacted=("contact_id", "count"),
        contracts_contacted=("is_converted_contract", "sum"),
        sending_cost_eur=("cost_eur", "sum"),
        avg_margin_per_contract_eur=("expected_net_margin_eur", "mean"),   # mean ignores missing margins
    )
    .join(
        holdout.groupby(["channel", "segment"])
        .agg(
            contacts_holdout=("contact_id", "count"),
            contracts_holdout=("is_converted_contract", "sum"),
        )
    )
    .reset_index()
)

# Step 2: derive the KPIs
kpis = side_by_side
kpis["contract_rate_contacted_pct"] = (100 * kpis["contracts_contacted"] / kpis["contacts_contacted"]).round(2)
kpis["contract_rate_holdout_pct"] = (100 * kpis["contracts_holdout"] / kpis["contacts_holdout"]).round(2)
kpis["difference_pp"] = (kpis["contract_rate_contacted_pct"] - kpis["contract_rate_holdout_pct"]).round(2)
kpis["incremental_contracts"] = (kpis["difference_pp"] / 100 * kpis["contacts_contacted"]).round(0)
kpis["cost_per_incremental_contract_eur"] = np.where(
    kpis["incremental_contracts"] > 0,
    (kpis["sending_cost_eur"] / kpis["incremental_contracts"]).round(2),
    np.nan)
kpis["incremental_margin_eur"] = (kpis["incremental_contracts"] * kpis["avg_margin_per_contract_eur"]).round(0)
kpis["roi"] = ((kpis["incremental_margin_eur"] - kpis["sending_cost_eur"]) / kpis["sending_cost_eur"]).round(1)


def recommend(row):
    """Same rule as the Power BI 'Recommendation' measure."""
    if row["incremental_contracts"] <= 0 or row["roi"] < 0:
        return "Stop: no extra contracts"
    if row["difference_pp"] < MIN_DIFFERENCE_PP:
        return "Not proven: retest before scaling"
    return "Keep and prioritise"


kpis["recommendation"] = kpis.apply(recommend, axis=1)
kpis = kpis.sort_values("difference_pp", ascending=False).reset_index(drop=True)

save_table(kpis, "gold_campaign_kpis")

# COMMAND ----------

display(kpis[[
    "channel", "segment",
    "contacts_contacted", "contract_rate_contacted_pct",
    "contacts_holdout", "contract_rate_holdout_pct",
    "difference_pp", "incremental_contracts",
    "sending_cost_eur", "cost_per_incremental_contract_eur", "roi",
    "recommendation",
]])

# COMMAND ----------

# MAGIC %md ## 3. Budget and contracts by recommendation

# COMMAND ----------

savings = (
    kpis.groupby("recommendation", as_index=False)
    .agg(
        contacts=("contacts_contacted", "sum"),
        sending_cost_eur=("sending_cost_eur", "sum"),
        incremental_contracts=("incremental_contracts", "sum"),
    )
)
savings["sending_cost_eur"] = savings["sending_cost_eur"].round(0)
display(savings)

# COMMAND ----------

# MAGIC %md ## Validation

# COMMAND ----------

# The detailed table must add up to the fact table
fact_contacts, fact_contracts = len(contacts), int(contacts["is_converted_contract"].sum())
results_contacts, results_contracts = int(campaign_results["contacts"].sum()), int(campaign_results["contracts"].sum())

print(f"fact: {fact_contacts:,} contacts, {fact_contracts:,} contracts")
print(f"results: {results_contacts:,} contacts, {results_contracts:,} contracts")
assert fact_contacts == results_contacts, "Contact totals do not match"
assert fact_contracts == results_contracts, "Contract totals do not match"
