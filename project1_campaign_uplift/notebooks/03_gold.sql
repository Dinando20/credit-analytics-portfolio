-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 03 · Gold layer: attribution and star schema
-- MAGIC
-- MAGIC Builds the tables the Power BI report imports. Grain and purpose of each one:
-- MAGIC
-- MAGIC | Table | Grain | Purpose |
-- MAGIC |---|---|---|
-- MAGIC | `gold_application_attribution` | one row per application credited to a contact | attribution logic, reused by both facts |
-- MAGIC | `gold_dim_customer` | customer | segment, region, income band, age band |
-- MAGIC | `gold_dim_campaign` | campaign | name, month, send window, offer APR |
-- MAGIC | `gold_dim_channel` | channel | channel name and unit cost |
-- MAGIC | `gold_dim_date` | day | calendar attributes |
-- MAGIC | `gold_fact_contact` | contact (treatment **and** control) | conversion outcome within 30 days, cost, margin |
-- MAGIC | `gold_fact_contract` | contract | every financed contract, with its source (campaign or organic) |
-- MAGIC
-- MAGIC **Attribution rule.** An application is credited to the customer's most recent contact in the
-- MAGIC 30 days before it (last touch). Control contacts are attributed the same way: their conversion rate
-- MAGIC is the baseline, i.e. what happens without the campaign. A contact counts as converted once.
-- MAGIC
-- MAGIC **Margin assumption.** Expected net margin = 4% of the financed amount (simplified, synthetic).

-- COMMAND ----------

USE CATALOG workspace;
USE SCHEMA campaign;

-- COMMAND ----------

-- MAGIC %md ## Attribution: which contact gets credit for each application

-- COMMAND ----------

CREATE OR REPLACE TABLE gold_application_attribution
COMMENT 'Applications credited to a campaign contact: last touch within 30 days'
AS
WITH contact_application_pairs AS (
  -- Every application that falls within 30 days after a contact of the same customer
  SELECT
    c.contact_id,
    c.campaign_id,
    c.channel,
    c.test_group,
    c.contact_date,
    a.application_id,
    a.application_date
  FROM silver_contacts AS c
  JOIN silver_applications AS a
    ON  a.customer_id = c.customer_id
    AND a.application_date >= c.contact_date
    AND a.application_date <  date_add(c.contact_date, 30)
),
ranked AS (
  -- Last touch: the most recent contact before the application wins
  SELECT
    *,
    ROW_NUMBER() OVER (
      PARTITION BY application_id
      ORDER BY contact_date DESC, contact_id DESC
    ) AS touch_rank
  FROM contact_application_pairs
)
SELECT
  application_id,
  contact_id,
  campaign_id,
  channel,
  test_group,
  contact_date,
  application_date,
  datediff(application_date, contact_date) AS days_to_application
FROM ranked
WHERE touch_rank = 1;

-- COMMAND ----------

-- MAGIC %md ## Dimensions

-- COMMAND ----------

CREATE OR REPLACE TABLE gold_dim_customer
COMMENT 'Customer dimension'
AS
SELECT
  customer_id,
  segment,
  region,
  income_band,
  CASE
    WHEN age < 30 THEN '20-29'
    WHEN age < 40 THEN '30-39'
    WHEN age < 50 THEN '40-49'
    WHEN age < 60 THEN '50-59'
    ELSE '60+'
  END AS age_band,
  marketing_opt_out
FROM (
  SELECT *, floor(months_between(DATE'2026-12-01', birth_date) / 12) AS age
  FROM silver_customers
);

-- COMMAND ----------

CREATE OR REPLACE TABLE gold_dim_campaign
COMMENT 'Campaign dimension'
AS
SELECT
  campaign_id,
  campaign_name,
  product,
  start_date,
  end_date,
  date_format(start_date, 'yyyy-MM') AS campaign_month,
  offer_apr
FROM silver_campaigns;

-- COMMAND ----------

CREATE OR REPLACE TABLE gold_dim_channel
COMMENT 'Channel dimension with unit cost per contact'
AS
SELECT * FROM VALUES
  ('email', 'Email', CAST(0.01 AS DECIMAL(8,4))),
  ('sms',   'SMS',   CAST(0.06 AS DECIMAL(8,4)))
AS t(channel, channel_name, cost_per_contact_eur);

-- COMMAND ----------

CREATE OR REPLACE TABLE gold_dim_date
COMMENT 'Calendar dimension, April to December 2026'
AS
SELECT
  d                                        AS date,
  CAST(date_format(d, 'yyyyMMdd') AS INT)  AS date_key,
  year(d)                                  AS year,
  month(d)                                 AS month_number,
  date_format(d, 'MMM')                    AS month_name,
  date_format(d, 'yyyy-MM')                AS year_month,
  weekofyear(d)                            AS week_of_year,
  dayofweek(d)                             AS day_of_week,       -- 1 = Sunday
  date_format(d, 'EEE')                    AS day_name
FROM (
  SELECT explode(sequence(DATE'2026-04-01', DATE'2026-12-31', INTERVAL 1 DAY)) AS d
);

-- COMMAND ----------

-- MAGIC %md ## Facts

-- COMMAND ----------

CREATE OR REPLACE TABLE gold_fact_contact
COMMENT 'One row per campaign contact (treatment and control) with its outcome within 30 days'
AS
WITH first_application_per_contact AS (
  -- A contact may be credited with more than one application; keep the first one
  SELECT
    *,
    ROW_NUMBER() OVER (PARTITION BY contact_id ORDER BY application_date, application_id) AS app_rank
  FROM gold_application_attribution
)
SELECT
  c.contact_id,
  c.campaign_id,
  c.customer_id,
  c.channel,
  c.test_group,
  c.is_sent,
  c.contact_date,
  c.cost_eur,
  CAST(c.dq_opt_out_breach AS INT)                       AS dq_opt_out_breach,
  f.application_id,
  f.application_date,
  f.days_to_application,
  k.contract_id,
  k.contract_date,
  k.amount_financed,
  CAST(round(k.amount_financed * 0.04, 2) AS DECIMAL(12,2)) AS expected_net_margin_eur,
  CASE WHEN f.application_id IS NOT NULL THEN 1 ELSE 0 END  AS is_converted_application,
  CASE WHEN k.contract_id    IS NOT NULL THEN 1 ELSE 0 END  AS is_converted_contract
FROM silver_contacts AS c
LEFT JOIN first_application_per_contact AS f
  ON f.contact_id = c.contact_id
 AND f.app_rank = 1
LEFT JOIN silver_contracts AS k
  ON k.application_id = f.application_id;

-- COMMAND ----------

CREATE OR REPLACE TABLE gold_fact_contract
COMMENT 'Every financed contract, with the campaign contact it is attributed to (if any)'
AS
SELECT
  k.contract_id,
  k.application_id,
  k.customer_id,
  k.contract_date,
  a.application_date,
  k.amount_financed,
  k.term_months,
  k.apr,
  CAST(round(k.amount_financed * 0.04, 2) AS DECIMAL(12,2)) AS expected_net_margin_eur,
  t.contact_id,
  t.campaign_id,
  t.channel,
  CASE
    WHEN t.test_group = 'treatment' THEN 'Campaign (contacted)'
    WHEN t.test_group = 'control'   THEN 'Campaign holdout'
    ELSE 'Organic'
  END AS contract_source
FROM silver_contracts AS k
JOIN silver_applications AS a
  ON a.application_id = k.application_id
LEFT JOIN gold_application_attribution AS t
  ON t.application_id = k.application_id;

-- COMMAND ----------

-- MAGIC %md ## Validation

-- COMMAND ----------

-- Row counts must reconcile with silver: one fact row per contact and per contract
SELECT 'gold_fact_contact'  AS table_name,
       (SELECT count(*) FROM gold_fact_contact)  AS gold_rows,
       (SELECT count(*) FROM silver_contacts)    AS silver_rows
UNION ALL
SELECT 'gold_fact_contract',
       (SELECT count(*) FROM gold_fact_contract),
       (SELECT count(*) FROM silver_contracts);

-- COMMAND ----------

-- No contract may be credited to more than one contact
SELECT count(*) AS contracts_credited_twice
FROM (
  SELECT contract_id
  FROM gold_fact_contact
  WHERE contract_id IS NOT NULL
  GROUP BY contract_id
  HAVING count(*) > 1
);

-- COMMAND ----------

-- First look at the result: conversion to contract by channel, segment and group
SELECT
  f.channel,
  d.segment,
  f.test_group,
  count(*)                                         AS contacts,
  sum(f.is_converted_contract)                     AS contracts,
  round(100 * avg(f.is_converted_contract), 2)     AS contract_rate_pct
FROM gold_fact_contact AS f
JOIN gold_dim_customer AS d
  ON d.customer_id = f.customer_id
GROUP BY f.channel, d.segment, f.test_group
ORDER BY f.channel, d.segment, f.test_group;
