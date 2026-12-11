# Project 1 · Campaign uplift
 
> Personal portfolio project built on **fully synthetic data**. It models a consumer-credit marketing team and shows the method end to end; the findings are not real business results.
 
How many personal-loan contracts does a monthly pre-approved campaign **really** add? Part of the customers we contact would apply anyway, so this project compares contacted customers with a **holdout group** that was never contacted. The difference is the campaign's real effect.
 
| | |
|---|---|
| **Problem** | Marketing reported the conversion of contacted customers, with no comparison group. Nobody knew the real effect of each channel and segment, or whether the SMS budget was justified. |
| **Decision supported** | Stop SMS to recent borrowers (no extra contracts). Retest email to prospects and recent borrowers before scaling. Prioritise past borrowers, where SMS almost doubles the contract rate. |
| **Result** | 849 incremental contracts across six campaigns. Past borrowers by SMS: +2.1 pp and 311 extra contracts. A data quality layer caught 1,150 problem rows, including 150 opt-out breaches. |
 
## Architecture
 
```mermaid
flowchart LR
    A[Generator<br/>pandas, 5 CSV] --> B[Bronze<br/>01 pandas]
    B --> C[Silver<br/>02 pandas]
    C --> D[Gold<br/>03 SQL]
    D --> E[KPIs<br/>04 pandas]
    E --> F[Power BI<br/>2 pages, DAX]
    C --> G[(dq_results<br/>+ quarantine)]
    G -->|data quality page| F
```
 
| Step | Notebook | What it does |
|---|---|---|
| Data | `data_generator/generate_campaign_data.py` | Generates 5 CSV files (customers, campaigns, contacts, applications, contracts) with a fixed seed, a permanent 10% holdout and planted data quality issues |
| Bronze | `notebooks/01_ingest_bronze.py` | Loads each CSV as received (all strings) with lineage and load-time columns; reconciles row counts |
| Silver | `notebooks/02_silver_dq.py` | Types every column and runs 18 data quality checks: duplicates removed, broken rows quarantined, compliance issues flagged; history kept in `dq_results` |
| Gold | `notebooks/03_gold.sql` | Last-touch attribution (30-day window, `ROW_NUMBER()`) and a star schema: 2 facts, 4 dimensions |
| KPIs | `notebooks/04_campaign_kpis.py` | Contract rate contacted vs holdout, incremental contracts, cost per incremental contract, ROI and a recommendation per channel and segment |
| Report | `powerbi/campaign_uplift.pbip` | Two pages: campaign impact and data quality |

### Orchestration

The five steps run as one **Databricks Job** ([`jobs/campaign_uplift_pipeline.yml`](jobs/campaign_uplift_pipeline.yml)), on serverless compute. Each task depends on the previous one, and the job reads the notebooks straight from the `main` branch on GitHub, so what runs is always what is versioned. Every layer reconciles row counts and stops on a mismatch, so a failed check stops the job instead of loading partial data.

![Databricks Job run: generate_data, bronze, silver_dq, gold, kpis](docs/job.png)
 
## Results
 
| Channel | Segment | Contacted | Holdout | Difference | Extra contracts | Recommendation |
|---|---|---|---|---|---|---|
| SMS | past_borrower | 4.40% | 2.30% | +2.10 pp | 311 | Keep and prioritise |
| Email | past_borrower | 3.35% | 2.25% | +1.10 pp | 248 | Keep and prioritise |
| SMS | prospect | 1.84% | 1.01% | +0.83 pp | 145 | Keep and prioritise |
| Email | prospect | 1.78% | 1.37% | +0.41 pp | 108 | Not proven |
| Email | recent_borrower | 1.17% | 0.94% | +0.23 pp | 37 | Not proven |
| SMS | recent_borrower | 1.15% | 1.16% | −0.01 pp | 0 | Stop |
 
**Recommendation rule:** *Stop* when there are no extra contracts or ROI is negative; *Not proven* when the difference is below 0.5 pp (too small to trust with these group sizes); *Keep and prioritise* otherwise.
 
## Power BI report
 
![Campaign impact page](powerbi/campaign_impact.png)

![Data quality page](powerbi/data_quality.png)
 
- Star schema imported from the gold layer through the Databricks connector (SQL warehouse, Import mode).
- 21 DAX measures in a `_Metrics` table, created with a Tabular Editor script ([`add_measures.csx`](powerbi/add_measures.csx)); readable copy in [`measures.dax`](powerbi/measures.dax).
- Incremental contracts are calculated per channel × segment and then summed, because segments have very different baselines.
- Custom theme: [`credit_portfolio_theme.json`](powerbi/credit_portfolio_theme.json).
 
## How to run
 
1. Run `setup/00_create_schemas.sql` once (creates `workspace.campaign` and its `raw` volume).
2. Create the job from [`jobs/campaign_uplift_pipeline.yml`](jobs/campaign_uplift_pipeline.yml) (or run `generate_campaign_data` and notebooks `01` to `04` in order).
3. Open `powerbi/campaign_uplift.pbip`, set the data source to your SQL warehouse and refresh.
 
## Limitations
 
- Synthetic data with planted patterns.
- Cost includes sending only (email €0.01, SMS €0.06), so ROI looks high; margin is simplified to 4% of the financed amount.
- No statistical significance test: small differences are labelled *Not proven* by a business threshold.
- Last-touch attribution only.
 
Full step-by-step walkthrough: [docs/walkthrough.md](docs/walkthrough.md)
 
**Stack:** Python (pandas) · SQL · Databricks (Unity Catalog, Delta, Git folders) · Power BI · DAX · Tabular Editor · GitHub
 
