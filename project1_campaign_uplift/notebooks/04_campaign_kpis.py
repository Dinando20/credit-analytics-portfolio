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
# MAGIC All data is synthetic.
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

from pyspark.sql import functions as F

CATALOG = "workspace"
SCHEMA = "campaign"


def tbl(name):
    """Fully qualified table name."""
    return f"{CATALOG}.{SCHEMA}.{name}"


# Business rule: a difference below 0.5 pp is too small to trust with groups of this size,
# so we do not scale those combinations until a new test confirms them
MIN_DIFFERENCE_PP = 0.5

# COMMAND ----------

# MAGIC %md ## Contacts with their segment and campaign month

# COMMAND ----------

contacts = (
    spark.table(tbl("gold_fact_contact"))
    .join(spark.table(tbl("gold_dim_customer")).select("customer_id", "segment"), "customer_id")
    .join(spark.table(tbl("gold_dim_campaign")).select("campaign_id", "campaign_month"), "campaign_id")
)

# COMMAND ----------

# MAGIC %md ## 1. Detailed results (additive counts, used by Power BI)

# COMMAND ----------

campaign_results = (
    contacts
    .groupBy("campaign_id", "campaign_month", "channel", "segment", "test_group")
    .agg(
        F.count("*").alias("contacts"),
        F.sum("is_converted_application").alias("applications"),
        F.sum("is_converted_contract").alias("contracts"),
        F.sum("cost_eur").alias("sending_cost_eur"),
        F.coalesce(F.sum("expected_net_margin_eur"), F.lit(0)).alias("margin_eur"),
    )
)

campaign_results.write.mode("overwrite").option("overwriteSchema", True).saveAsTable(tbl("gold_campaign_results"))

# COMMAND ----------

# MAGIC %md ## 2. KPIs by channel and segment

# COMMAND ----------

is_contacted = F.col("test_group") == "treatment"
is_holdout = F.col("test_group") == "control"

# Step 1: put the contacted and holdout figures side by side, one row per channel and segment
side_by_side = (
    contacts
    .groupBy("channel", "segment")
    .agg(
        F.sum(F.when(is_contacted, 1).otherwise(0)).alias("contacts_contacted"),
        F.sum(F.when(is_contacted, F.col("is_converted_contract")).otherwise(0)).alias("contracts_contacted"),
        F.sum(F.when(is_holdout, 1).otherwise(0)).alias("contacts_holdout"),
        F.sum(F.when(is_holdout, F.col("is_converted_contract")).otherwise(0)).alias("contracts_holdout"),
        F.sum(F.when(is_contacted, F.col("cost_eur")).otherwise(0)).cast("double").alias("sending_cost_eur"),
        F.avg(F.when(is_contacted, F.col("expected_net_margin_eur"))).cast("double").alias("avg_margin_per_contract_eur"),
    )
)

# Step 2: derive the KPIs
campaign_kpis = (
    side_by_side
    .withColumn("contract_rate_contacted_pct", F.round(100 * F.col("contracts_contacted") / F.col("contacts_contacted"), 2))
    .withColumn("contract_rate_holdout_pct", F.round(100 * F.col("contracts_holdout") / F.col("contacts_holdout"), 2))
    .withColumn("difference_pp", F.round(F.col("contract_rate_contacted_pct") - F.col("contract_rate_holdout_pct"), 2))
    .withColumn("incremental_contracts", F.round(F.col("difference_pp") / 100 * F.col("contacts_contacted"), 0))
    .withColumn("cost_per_incremental_contract_eur",
                F.when(F.col("incremental_contracts") > 0,
                       F.round(F.col("sending_cost_eur") / F.col("incremental_contracts"), 2)))
    .withColumn("incremental_margin_eur", F.round(F.col("incremental_contracts") * F.col("avg_margin_per_contract_eur"), 0))
    .withColumn("roi", F.round((F.col("incremental_margin_eur") - F.col("sending_cost_eur")) / F.col("sending_cost_eur"), 1))
    .withColumn("recommendation",
                F.when((F.col("incremental_contracts") <= 0) | (F.col("roi") < 0), "Stop: no extra contracts")
                 .when(F.col("difference_pp") < MIN_DIFFERENCE_PP, "Not proven: retest before scaling")
                 .otherwise("Keep and prioritise"))
    .orderBy(F.col("difference_pp").desc())
)

campaign_kpis.write.mode("overwrite").option("overwriteSchema", True).saveAsTable(tbl("gold_campaign_kpis"))

# COMMAND ----------

display(
    campaign_kpis.select(
        "channel", "segment",
        "contacts_contacted", "contract_rate_contacted_pct",
        "contacts_holdout", "contract_rate_holdout_pct",
        "difference_pp", "incremental_contracts",
        "sending_cost_eur", "cost_per_incremental_contract_eur", "roi",
        "recommendation",
    )
)

# COMMAND ----------

# MAGIC %md ## 3. Budget and contracts by recommendation

# COMMAND ----------

savings = (
    campaign_kpis
    .groupBy("recommendation")
    .agg(
        F.sum("contacts_contacted").alias("contacts"),
        F.round(F.sum("sending_cost_eur"), 0).alias("sending_cost_eur"),
        F.sum("incremental_contracts").alias("incremental_contracts"),
    )
)
display(savings)

# COMMAND ----------

# MAGIC %md ## Validation

# COMMAND ----------

# The detailed table must add up to the fact table
fact_totals = spark.table(tbl("gold_fact_contact")).agg(
    F.count("*").alias("contacts"), F.sum("is_converted_contract").alias("contracts")).first()
results_totals = spark.table(tbl("gold_campaign_results")).agg(
    F.sum("contacts").alias("contacts"), F.sum("contracts").alias("contracts")).first()

print(f"fact: {fact_totals['contacts']:,} contacts, {fact_totals['contracts']:,} contracts")
print(f"results: {results_totals['contacts']:,} contacts, {results_totals['contracts']:,} contracts")
assert fact_totals["contacts"] == results_totals["contacts"], "Contact totals do not match"
assert fact_totals["contracts"] == results_totals["contracts"], "Contract totals do not match"
