-- One-time setup: schemas and raw volumes in Unity Catalog (Databricks Free Edition)
CREATE SCHEMA IF NOT EXISTS workspace.campaign;
CREATE SCHEMA IF NOT EXISTS workspace.risk;
CREATE VOLUME IF NOT EXISTS workspace.campaign.raw;
CREATE VOLUME IF NOT EXISTS workspace.risk.raw;