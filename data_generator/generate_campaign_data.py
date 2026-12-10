# Databricks notebook source
# MAGIC %md
# MAGIC # Synthetic data generator: Project 1, campaign uplift
# MAGIC
# MAGIC Generates **fully synthetic** data for a consumer-credit marketing scenario:
# MAGIC monthly pre-approved personal loan campaigns sent by email and SMS, with a permanent 10% holdout (control) group.
# MAGIC
# MAGIC Output (CSV) in `/Volumes/workspace/campaign/raw/`:
# MAGIC
# MAGIC | File | Grain |
# MAGIC |---|---|
# MAGIC | `customers.csv` | one row per customer |
# MAGIC | `campaigns.csv` | one row per monthly campaign |
# MAGIC | `contacts.csv` | one row per customer selected for a campaign (treatment or control) |
# MAGIC | `applications.csv` | one row per credit application |
# MAGIC | `contracts.csv` | one row per financed contract |
# MAGIC
# MAGIC **Patterns planted on purpose** (so the analysis has something to find):
# MAGIC - Recent borrowers barely react to campaigns: no real uplift by email or SMS.
# MAGIC - Past borrowers react strongly, especially to SMS.
# MAGIC - Data quality issues: exact duplicate contacts, contacts with unknown customers,
# MAGIC   contact dates outside the campaign window, and opted-out customers who were contacted.

# COMMAND ----------

import numpy as np
import pandas as pd

# Fixed seed: every run produces exactly the same data
SEED = 42
rng = np.random.default_rng(SEED)

OUTPUT_DIR = "/Volumes/workspace/campaign/raw"

N_CUSTOMERS = 50_000
CONTACTS_PER_CAMPAIGN = 20_000
CONTROL_SHARE = 0.10           # permanent holdout share: selected but never contacted
EMAIL_SHARE = 0.60             # remaining share goes to SMS
COST_PER_CONTACT = {"email": 0.01, "sms": 0.06}   # EUR
APPROVAL_RATE = 0.75
CONVERSION_WINDOW_DAYS = 30

# Baseline 30-day application rate without any campaign, by segment
BASE_RATE = {"recent_borrower": 0.010, "past_borrower": 0.025, "prospect": 0.008}

# True incremental effect (percentage points as a fraction) of being contacted
TRUE_UPLIFT = {
    ("email", "recent_borrower"): 0.001,
    ("sms",   "recent_borrower"): 0.000,
    ("email", "past_borrower"):   0.015,
    ("sms",   "past_borrower"):   0.025,
    ("email", "prospect"):        0.008,
    ("sms",   "prospect"):        0.010,
}


def random_dates(start, end, size):
    """Uniform random dates between start and end (inclusive)."""
    start, end = pd.Timestamp(start), pd.Timestamp(end)
    offsets = rng.integers(0, (end - start).days + 1, size)
    return start + pd.to_timedelta(offsets, unit="D")

# COMMAND ----------

# MAGIC %md ## Customers

# COMMAND ----------

customer_ids = np.arange(100_001, 100_001 + N_CUSTOMERS)
segments = rng.choice(list(BASE_RATE.keys()), N_CUSTOMERS, p=[0.25, 0.35, 0.40])
ages = rng.integers(20, 71, N_CUSTOMERS)
birth_dates = pd.Timestamp("2026-06-01") - pd.to_timedelta(ages * 365 + rng.integers(0, 365, N_CUSTOMERS), unit="D")
opt_out = rng.random(N_CUSTOMERS) < 0.06

customers = pd.DataFrame({
    "customer_id": customer_ids,
    "birth_date": birth_dates.date,
    "region": rng.choice(["Norte", "Centro", "Lisboa", "Alentejo", "Algarve", "Acores", "Madeira"],
                         N_CUSTOMERS, p=[0.34, 0.21, 0.28, 0.07, 0.05, 0.025, 0.025]),
    "segment": segments,
    "income_band": rng.choice(["<1000", "1000-1500", "1500-2500", ">2500"], N_CUSTOMERS, p=[0.25, 0.35, 0.28, 0.12]),
    "marketing_opt_out": opt_out.astype(int),
    "opt_out_date": np.where(opt_out, random_dates("2024-01-01", "2026-04-30", N_CUSTOMERS).date, None),
    "created_at": random_dates("2015-01-01", "2026-04-30", N_CUSTOMERS).date,
})

# COMMAND ----------

# MAGIC %md ## Campaigns (one per month, May to October 2026)

# COMMAND ----------

campaign_starts = pd.date_range("2026-05-01", "2026-10-01", freq="MS")
campaigns = pd.DataFrame({
    "campaign_id": np.arange(1, len(campaign_starts) + 1),
    "campaign_name": [f"PL_PREAPPROVED_{d:%Y_%m}" for d in campaign_starts],
    "product": "personal_loan",
    "start_date": campaign_starts.date,
    "end_date": (campaign_starts + pd.Timedelta(days=6)).date,   # 7-day send window
    "offer_apr": np.round(rng.uniform(7.9, 9.9, len(campaign_starts)), 2),
})

# COMMAND ----------

# MAGIC %md ## Contacts and the responses they trigger

# COMMAND ----------

eligible = customers.loc[customers["marketing_opt_out"] == 0, ["customer_id", "segment"]]

# Permanent holdout: 10% of customers are never contacted, in any campaign.
# This keeps the control group clean (no carry-over from earlier campaigns).
holdout_ids = set(eligible["customer_id"].sample(frac=CONTROL_SHARE, random_state=SEED))
contact_frames, application_frames = [], []
next_contact_id = 1

for camp in campaigns.itertuples():
    selected = eligible.sample(CONTACTS_PER_CAMPAIGN, random_state=SEED + camp.campaign_id).reset_index(drop=True)
    n = len(selected)
    channel = rng.choice(["email", "sms"], n, p=[EMAIL_SHARE, 1 - EMAIL_SHARE])
    is_control = selected["customer_id"].isin(holdout_ids).values
    contact_date = random_dates(camp.start_date, camp.end_date, n)

    df = pd.DataFrame({
        "contact_id": np.arange(next_contact_id, next_contact_id + n),
        "campaign_id": camp.campaign_id,
        "customer_id": selected["customer_id"].values,
        "channel": channel,
        "test_group": np.where(is_control, "control", "treatment"),
        "is_sent": (~is_control).astype(int),
        "contact_date": contact_date.date,
        "cost_eur": np.where(is_control, 0.0, [COST_PER_CONTACT[c] for c in channel]),
    })
    next_contact_id += n

    # Probability of applying within the window: baseline + true uplift if contacted
    base = selected["segment"].map(BASE_RATE).values
    uplift = np.array([TRUE_UPLIFT[(c, s)] for c, s in zip(channel, selected["segment"])])
    p_apply = base + uplift * (~is_control)
    applied = rng.random(n) < p_apply

    apps = df.loc[applied, ["customer_id", "contact_date"]].copy()
    apps["application_date"] = (pd.to_datetime(apps["contact_date"])
                                + pd.to_timedelta(rng.integers(0, CONVERSION_WINDOW_DAYS, len(apps)), unit="D")).dt.date
    application_frames.append(apps[["customer_id", "application_date"]])
    contact_frames.append(df)

contacts = pd.concat(contact_frames, ignore_index=True)

# COMMAND ----------

# MAGIC %md ## Organic applications (not driven by any campaign)

# COMMAND ----------

N_ORGANIC = 2_500
organic = pd.DataFrame({
    "customer_id": rng.choice(customer_ids, N_ORGANIC),
    "application_date": random_dates("2026-05-01", "2026-11-30", N_ORGANIC).date,
})

applications = pd.concat(application_frames + [organic], ignore_index=True)
applications = applications.sort_values("application_date").reset_index(drop=True)
n_apps = len(applications)
applications.insert(0, "application_id", np.arange(500_001, 500_001 + n_apps))
applications["amount_requested"] = np.clip(np.round(rng.lognormal(np.log(8_000), 0.6, n_apps), -2), 1_000, 40_000)
applications["application_channel"] = rng.choice(["web", "app", "phone", "partner"], n_apps, p=[0.45, 0.30, 0.15, 0.10])
applications["status"] = np.where(rng.random(n_apps) < APPROVAL_RATE, "approved", "rejected")

# COMMAND ----------

# MAGIC %md ## Contracts (approved applications that were financed)

# COMMAND ----------

approved = applications[applications["status"] == "approved"].reset_index(drop=True)
n_ctr = len(approved)
contracts = pd.DataFrame({
    "contract_id": np.arange(900_001, 900_001 + n_ctr),
    "application_id": approved["application_id"],
    "customer_id": approved["customer_id"],
    "contract_date": (pd.to_datetime(approved["application_date"])
                      + pd.to_timedelta(rng.integers(0, 7, n_ctr), unit="D")).dt.date,
    # Financed amount can be slightly below the requested amount
    "amount_financed": np.round(approved["amount_requested"] * rng.uniform(0.85, 1.0, n_ctr), -2),
    "term_months": rng.choice([24, 36, 48, 60, 72, 84], n_ctr, p=[0.10, 0.20, 0.25, 0.25, 0.12, 0.08]),
    "apr": np.round(rng.uniform(7.5, 14.0, n_ctr), 2),
})

# COMMAND ----------

# MAGIC %md ## Plant data quality issues

# COMMAND ----------

# 1) Exact duplicate rows (e.g. the export ran twice for part of a batch)
dupes = contacts.sample(frac=0.005, random_state=SEED)

# 2) Contacts whose customer does not exist in the customer table
orphans = contacts.sample(40, random_state=SEED + 1).copy()
orphans["customer_id"] = rng.integers(990_000, 999_999, len(orphans))
orphans["contact_id"] = np.arange(next_contact_id, next_contact_id + len(orphans))
next_contact_id += len(orphans)

# 3) Opted-out customers who were contacted anyway (compliance issue)
opted_out_ids = customers.loc[customers["marketing_opt_out"] == 1, "customer_id"].values
opt_out_hits = contacts[contacts["test_group"] == "treatment"].sample(150, random_state=SEED + 2).copy()
opt_out_hits["customer_id"] = rng.choice(opted_out_ids, len(opt_out_hits), replace=False)
opt_out_hits["contact_id"] = np.arange(next_contact_id, next_contact_id + len(opt_out_hits))

# 4) Contact dates outside the campaign send window (about 0.3% of rows)
bad_dates_idx = contacts.sample(frac=0.003, random_state=SEED + 3).index
contacts.loc[bad_dates_idx, "contact_date"] = (
    pd.to_datetime(contacts.loc[bad_dates_idx, "contact_date"]) - pd.Timedelta(days=20)).dt.date

contacts = pd.concat([contacts, dupes, orphans, opt_out_hits], ignore_index=True)
contacts = contacts.sample(frac=1, random_state=SEED).reset_index(drop=True)   # shuffle row order

# COMMAND ----------

# MAGIC %md ## Write CSV files to the volume

# COMMAND ----------

outputs = {
    "customers": customers,
    "campaigns": campaigns,
    "contacts": contacts,
    "applications": applications,
    "contracts": contracts,
}
for name, df in outputs.items():
    df.to_csv(f"{OUTPUT_DIR}/{name}.csv", index=False)
    print(f"{name:<13} {len(df):>8,} rows -> {OUTPUT_DIR}/{name}.csv")
