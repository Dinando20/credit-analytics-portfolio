# Project 1: Campaign uplift, end-to-end walkthrough

Dec 10, 2026 · @Diogo

## Summary

A personal portfolio project built on fully synthetic data that models a consumer-credit marketing team. It measures how many personal-loan contracts a monthly pre-approved campaign really adds, by comparing contacted customers with a holdout group that was never contacted.

|  |  |
| --- | --- |
| **Problem** | Marketing reported the conversion of contacted customers, but part of them would have applied anyway. Without a comparison group, nobody knew the real effect of each channel and segment, or whether the SMS budget was justified. |
| **Decision supported** | Stop SMS to recent borrowers (no extra contracts). Retest email to prospects and recent borrowers before scaling. Prioritise past borrowers, where SMS almost doubles the contract rate. |
| **Result** | 849 incremental contracts across six campaigns. Contacts that added nothing cost about EUR 640 in SMS alone; past borrowers by SMS gave +2.1 pp and 311 extra contracts. A data quality layer caught 1,150 problem rows, including 150 opt-out breaches. |

**Stack:** Python (pandas), SQL, Databricks Free Edition (Unity Catalog, Delta tables, Git folders), GitHub, Power BI Desktop with DAX and Tabular Editor.

## Architecture

&#91;embedded content: pipeline · generator, bronze, silver, gold, KPIs, Power BI\]

Each box is one notebook in the Git folder; silver also writes the data quality history that feeds the second report page.

## Step 1: Setup

The goal was a reproducible environment where every piece of code lives in GitHub and runs in Databricks.

1. **GitHub repository.** Created `credit-analytics-portfolio` (public, MIT licence, Python `.gitignore`). Cloned it in VS Code and created the folder structure with a PowerShell script. Added `.env`, `*.csv` and `__pycache__/` to `.gitignore` so that tokens and generated data never reach the repo.
2. **Databricks workspace.** Used Databricks Free Edition: serverless compute and a Serverless Starter SQL Warehouse, with Unity Catalog and the default catalog `workspace`.
3. **Git integration.** Linked the GitHub account in *Settings → Linked accounts* (Databricks GitHub App, access limited to this repository). Created a **Git folder** in the workspace, so notebooks are versioned and can be pulled, committed and pushed from Databricks.
4. **Unity Catalog objects.** Ran a setup script (`setup/00_create_schemas.sql`) in the SQL Editor:
   - schemas `workspace.campaign` (Project 1) and `workspace.risk` (Project 2)
   - a managed volume `raw` in each schema, the landing zone for CSV files
5. **Naming convention (medallion).** `raw` volume → `bronze_*` (as received) → `silver_*` (typed, cleaned, validated) → `gold_*` (analysis and reporting). A `dq_results` table keeps the history of every data quality check.

## Step 2: Synthetic data

Notebook `data_generator/generate_campaign_data.py` (Python, pandas and NumPy) writes five CSV files to `/Volumes/workspace/campaign/raw/`. A fixed random seed (42) makes every run produce exactly the same data.

| File | Rows | Grain and content |
| --- | --- | --- |
| `customers.csv` | 50,000 | One row per customer: birth date, region, segment, income band, marketing opt-out flag and date |
| `campaigns.csv` | 6 | One pre-approved personal-loan campaign per month, May to October 2026, with a 7-day send window |
| `contacts.csv` | 120,790 | One row per customer selected for a campaign: channel (email 60% / SMS 40%), group (treatment or control), sent flag, cost |
| `applications.csv` | \~5,300 | Credit applications: campaign-driven and organic, amount requested, channel, approved or rejected (75% approval) |
| `contracts.csv` | \~4,000 | Financed contracts: amount, term, APR |

**Design choices**

- **Three segments:** recent borrowers (25%), past borrowers (35%), prospects (40%), each with its own baseline application rate.
- **Permanent holdout:** 10% of eligible customers are never contacted, in any campaign. A new random control group per campaign would be contaminated by earlier campaigns; a permanent one keeps the baseline clean.
- **Opted-out customers** are excluded from selection, as they would be in a real campaign.
- **Organic applications** (2,500) add realistic noise that is not caused by any campaign.

**Patterns planted on purpose**, so the analysis has something to find:

- Past borrowers respond strongly, especially to SMS.
- Recent borrowers barely respond to either channel; SMS adds nothing.
- Data quality issues: about 600 exact duplicate contacts, 40 contacts with unknown customers, about 360 contact dates outside the send window and 150 opted-out customers who were contacted anyway.

## Step 3: Bronze ingestion

Notebook `01_ingest_bronze.py` (pandas) loads each CSV into a Delta table `workspace.campaign.bronze_<name>` exactly as it arrives. The data is small (about 120k rows), so all transformations in this project use pandas; Spark is only used to save each DataFrame as a table (`spark.createDataFrame(df).write.saveAsTable(...)`). At a larger scale the same logic would move to PySpark.

- **Every column read as text** (`pd.read_csv(dtype=str, keep_default_na=False)`): nothing is lost or silently converted at ingestion; typing happens in silver.
- **Two audit columns:** `_source_file` (the file path, for lineage) and `_ingested_at` (load timestamp).
- **Full reload** (`mode("overwrite")`), because the generator rewrites the files on every run.
- **Reconciliation:** row count in each file versus row count in its table. The notebook stops with an `assert` if any pair does not match, so a scheduled job would fail visibly instead of loading partial data. Result: 5 of 5 tables OK.

## Step 4: Silver layer and data quality

Notebook `02_silver_dq.py` (pandas) converts every column to its proper type (ids with `pd.to_numeric`, dates with `pd.to_datetime`, invalid values becoming missing) and runs 18 data quality checks. Each check has one of three actions:

- **Removed:** the row is dropped (exact duplicates).
- **Quarantined:** the row moves to a `*_quarantine` table with a `dq_reason` column and stays out of the analysis.
- **Flagged:** the row stays in silver with a `dq_*` column so it can be reported (for example compliance issues, where the contact really happened).

| Table | Check | Severity | Action | Rows found |
| --- | --- | --- | --- | --- |
| contacts | duplicate\_contact (same campaign, customer and channel) | warning | removed | 600 |
| contacts | date\_outside\_window | critical | quarantined | 360 |
| contacts | opt\_out\_breach (sent after opt-out) | critical | flagged | 150 |
| contacts | orphan\_customer | critical | quarantined | 40 |
| contacts | missing\_key, unknown\_campaign, invalid\_channel, group\_inconsistent | critical | quarantined | 0 |
| customers | duplicate\_customer\_id, invalid\_segment, opt\_out\_inconsistent | critical / warning | removed / flagged | 0 |
| campaigns | end\_before\_start | critical | flagged | 0 |
| applications | orphan\_customer, invalid\_amount, invalid\_status | critical | quarantined | 0 |
| contracts | application\_not\_approved, contract\_before\_application, financed\_above\_requested | critical / warning | quarantined / flagged | 0 |

**How it is built**

- Duplicates are found with `duplicated()` on campaign, customer and channel after sorting by `contact_id`, keeping the lowest `contact_id` (and the earliest date if two copies disagree).
- Each check is a boolean `dq_*` column; matches against customers and campaigns use `merge(..., indicator=True)` to spot rows with no match, and the quarantine reason lists the flags a row breaks.
- A `log_check` helper records each result (run id, timestamp, table, check, severity, action, failed rows, total rows, %) and the notebook **appends** them to `dq_results`, which keeps the history of every run and feeds the Power BI quality page.
- **Reconciliation:** bronze 120,790 = silver 119,790 + quarantine 400 + duplicates removed 600. The notebook asserts this equality, so no row can disappear unnoticed.

## Step 5: Gold layer, attribution and star schema

Notebook `03_gold.sql` is written in SQL on purpose, to show SQL next to the Python of the earlier layers. Every table carries a `COMMENT`, which documents it in Unity Catalog.

**Attribution rule (`gold_application_attribution`).** An application is credited to the customer's most recent contact in the 30 days before it (last touch).

1. A CTE joins contacts to applications of the same customer with a date-range condition: `application_date >= contact_date AND application_date < date_add(contact_date, 30)`.
2. `ROW_NUMBER() OVER (PARTITION BY application_id ORDER BY contact_date DESC, contact_id DESC)` ranks the candidate contacts; rank 1 wins.
3. Holdout contacts are attributed in exactly the same way. Their conversion rate is the baseline: what happens without the campaign.

**Star schema**

| Table | Type | Grain | Key columns |
| --- | --- | --- | --- |
| `gold_fact_contact` | Fact | One row per contact (treatment and control) | conversion flags (application, contract), cost, financed amount, expected margin, opt-out breach flag |
| `gold_fact_contract` | Fact | One row per contract | amount, term, APR, source: campaign, holdout or organic |
| `gold_dim_customer` | Dimension | Customer | segment, region, income band, age band |
| `gold_dim_campaign` | Dimension | Campaign | name, month, send window, offer APR |
| `gold_dim_channel` | Dimension | Channel | channel name, cost per contact |
| `gold_dim_date` | Dimension | Day | built with `explode(sequence(...))`, April to December 2026 |

In `gold_fact_contact` a contact counts as converted once: a second `ROW_NUMBER()` keeps only its first credited application. Expected net margin is a simplifying assumption: 4% of the financed amount.

**Validation queries at the end of the notebook**

- Row counts reconcile with silver: 119,790 contacts and 3,973 contracts.
- No contract is credited to more than one contact (result: 0).
- A first look at contract rates by channel, segment and group, to confirm the patterns before building KPIs.

## Step 6: Campaign KPIs

Notebook `04_campaign_kpis.py` (pandas, `groupby` and `agg`) answers the business question with aggregations and simple arithmetic: how many contracts did the campaign add, and at what cost? The campaign's real effect is the difference between the contacted group and the holdout group.

| KPI | Formula |
| --- | --- |
| Contract rate | contracts / contacts |
| Difference vs holdout (pp) | contract rate contacted − contract rate holdout |
| Incremental contracts | difference × contacts in the contacted group |
| Cost per incremental contract | sending cost / incremental contracts |
| Incremental margin | incremental contracts × average margin per contract |
| ROI | (incremental margin − sending cost) / sending cost |

**Results (six campaigns, May to October 2026)**

| Channel | Segment | Contacted | Holdout | Difference | Extra contracts | Recommendation |
| --- | --- | --- | --- | --- | --- | --- |
| SMS | past\_borrower | 4.40% | 2.30% | +2.10 pp | 311 | Keep and prioritise |
| Email | past\_borrower | 3.35% | 2.25% | +1.10 pp | 248 | Keep and prioritise |
| SMS | prospect | 1.84% | 1.01% | +0.83 pp | 145 | Keep and prioritise |
| Email | prospect | 1.78% | 1.37% | +0.41 pp | 108 | Not proven |
| Email | recent\_borrower | 1.17% | 0.94% | +0.23 pp | 37 | Not proven |
| SMS | recent\_borrower | 1.15% | 1.16% | −0.01 pp | 0 | Stop |

**Recommendation rule**

- **Stop** when the contacted group gets no extra contracts, or ROI is negative.
- **Not proven** when the difference is below 0.5 pp: too small to trust with holdout groups of 1,200 to 2,800 customers, so it is retested before any budget moves.
- **Keep and prioritise** otherwise.

The rule was revised once. The first version said “Stop” for every difference under 0.5 pp, but because cost includes sending only, those groups still showed positive ROI. Stopping something with positive ROI is incoherent, so the small-difference case became “Not proven”.

**Outputs**

- `gold_campaign_results`: additive counts by campaign, channel, segment and group, for Power BI.
- `gold_campaign_kpis`: the table above, already calculated.
- Validation: totals in `gold_campaign_results` match the fact table (119,790 contacts, 2,695 contracts).

## Step 7: Power BI report

**Connection.** Power BI Desktop → Get Data → Databricks, using the SQL warehouse's server hostname and HTTP path, authenticated with a personal access token scoped to BI tools. Import mode. Only the gold tables and `dq_results` are imported; `gold_campaign_kpis` is not, because measures recalculate the KPIs and respond to slicers.

**Model.** Star schema with single-direction, many-to-one relationships from `gold_fact_contact` to the four dimensions (customer, campaign, channel, date). `gold_dim_date` is marked as the date table; Auto date/time is off. `dq_results` stands alone.

**Measures.** Twenty DAX measures in a dedicated `_Measures` table, organised in display folders (Volumes, Rates, Impact, Data quality), each with a format string and a description. They were added with a **Tabular Editor C# script** (`add_measures.csx`), so the whole set can be recreated in one run.

- **Incremental Contracts** uses `SUMX` over `SUMMARIZE(channel, segment)`. The difference is computed inside each channel × segment and then summed; computing it once at total level would mix segments with very different baselines and give a wrong number.
- **Recommendation** reproduces the notebook rule with `SWITCH(TRUE(), …)`, wrapped in `ISINSCOPE` so it is blank on the total row. A companion measure returns a hex colour for conditional formatting.
- **Data quality measures** read the latest run with `CALCULATE(MAX(run_ts), ALL(dq_results))`; an `Is Last DQ Run` measure filters the table to that run, so history never duplicates rows.

**Page 1: Campaign impact**

- Slicers: channel, campaign month.
- Cards: contacts contacted, contract rate contacted, contract rate holdout, incremental contracts.
- Main table by channel and segment, with the recommendation colour-coded (green, amber, red).
- Clustered bar chart: difference vs holdout by segment and channel; the recent-borrower bars sit at zero.
- Line chart: contract rate contacted vs holdout by month, on a single Y axis (a dual axis made the lines cross when the contacted rate was always higher).

**Page 2: Data quality**

- Last run timestamp; cards for checks run (18), checks with issues (4), rows affected (1,150) and opt-out breaches (150, in red).
- Table of all checks, issues first and sorted by rows affected, with status colour-coded and severity shown.
- `failed_pct` uses a custom format `0.00"%"`, because the value is already a percentage; the built-in Percentage format multiplied it by 100 a second time.

**Design.** A custom JSON theme (`credit_portfolio_theme.json`): green as the primary colour for the contacted group, grey for the holdout reference, dark blue headers, white card backgrounds, and green, amber and red reserved for good, neutral and bad.

## Step 8: Orchestration as a Databricks Job

The pipeline runs as one Databricks Job, `campaign_uplift_pipeline`, defined in `jobs/campaign_uplift_pipeline.yml`.

- **Five notebook tasks in a chain:** `generate_data` → `bronze` → `silver_dq` → `gold` → `kpis`, each depending on the previous one, all on serverless compute.
- **Source: Git.** The job reads the notebooks straight from the `main` branch on GitHub, so what runs is always what is versioned; no copy in the workspace can drift.
- **Fails loudly.** The reconciliation `assert` at the end of bronze, silver and KPIs stops the task, and the tasks after it do not run.
- **Why a Job and not a declarative ETL pipeline:** the notebooks are plain pandas and SQL. A Lakeflow Declarative Pipeline would need the layers rewritten as streaming tables and materialized views.
- A clean run takes about two minutes. Each run appends its checks to `dq_results`, which is why the report filters on the latest run.

![Databricks Job run](job.png)

## Limitations and next steps

- **Synthetic data.** Patterns were planted on purpose; the project shows the method, not a real business finding.
- **Cost includes sending only** (email EUR 0.01, SMS EUR 0.06), which makes ROI look very high. A real case would add team, creative, platform and offer costs.
- **Margin is simplified** to 4% of the financed amount, with no credit-risk cost.
- **No statistical test.** Small differences are treated as “Not proven” by a business threshold (0.5 pp). The next step would be a significance test, done with a data science team, before moving budget.
- **Last-touch attribution** credits only the latest contact; a customer contacted in several campaigns could be credited differently under another rule.
- **Next steps:** publish the report to the Power BI Service with scheduled refresh after each job run, and add an alert when a new data quality issue appears.


## Repository structure

```
credit-analytics-portfolio/
├── setup/
│   └── 00_create_schemas.sql
├── data_generator/
│   └── generate_campaign_data.py
└── project1_campaign_uplift/
    ├── notebooks/
    │   ├── 01_ingest_bronze.py
    │   ├── 02_silver_dq.py
    │   ├── 03_gold.sql
    │   └── 04_campaign_kpis.py
    ├── jobs/
    │   └── campaign_uplift_pipeline.yml
    ├── powerbi/
    │   ├── campaign_uplift.pbip (+ .Report and .SemanticModel folders)
    │   ├── measures.dax
    │   ├── add_measures.csx
    │   ├── credit_portfolio_theme.json
    │   └── campaign_impact.png, data_quality.png
    └── docs/
        ├── walkthrough.md
        └── job.png
```

Run order: `00_create_schemas.sql` once, then the Databricks Job (generator and notebooks 01 to 04), then refresh the Power BI report.
