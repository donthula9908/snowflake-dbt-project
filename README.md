# Snowflake & dbt ELT Analytics Platform

[![Snowflake](https://img.shields.io/badge/Snowflake-29B5E8?style=flat&logo=snowflake&logoColor=white)](https://snowflake.com)
[![dbt](https://img.shields.io/badge/dbt-FF694B?style=flat&logo=dbt&logoColor=white)](https://www.getdbt.com)
[![Python](https://img.shields.io/badge/Python-3776AB?style=flat&logo=python&logoColor=white)](https://python.org)
[![SQL](https://img.shields.io/badge/SQL-4479A1?style=flat&logo=postgresql&logoColor=white)](https://www.postgresql.org)
[![Airflow](https://img.shields.io/badge/Airflow-017CEE?style=flat&logo=apacheairflow&logoColor=white)](https://airflow.apache.org)

## 📌 Overview

Production **Snowflake + dbt** ELT platform for an e-commerce client migrated from a legacy Oracle data warehouse. Uses **Snowpipe** for continuous loading, **Streams & Tasks** for CDC-driven transformations, and **dbt Core** for all transformation logic with full lineage, testing, and documentation.

Replaced a 12-hour overnight batch process with a continuous ELT pipeline delivering data in under 10 minutes.

---

## 🏗️ Architecture

```
┌─────────────────────────────────────────────────────────────────────┐
│                         DATA SOURCES                                │
│  ┌──────────┐  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐  │
│  │ Postgres  │  │ Shopify API │  │  Salesforce │  │  CSV/Excel  │  │
│  │(Transact.)│  │             │  │             │  │  (Finance)  │  │
│  └────┬──────┘  └──────┬──────┘  └──────┬──────┘  └──────┬──────┘  │
└───────┼────────────────┼─────────────────┼────────────────┼─────────┘
        │                │                 │                │
        ▼                ▼                 ▼                │
┌─────────────────────────────────────────────────────────────────────┐
│           FIVETRAN / AIRBYTE (EL — Extract & Load)                  │
│                  → Snowflake RAW schema                             │
└────────────────────────────┬────────────────────────────────────────┘
                             │           ▲ Snowpipe for flat files
                             ▼
┌─────────────────────────────────────────────────────────────────────┐
│                        SNOWFLAKE                                    │
│                                                                     │
│  ┌──────────────┐  ┌──────────────────┐  ┌──────────────────────┐  │
│  │  RAW schema  │  │ STAGING schema   │  │  MARTS schema        │  │
│  │  (raw loads) │  │ (dbt staging)    │  │  (dbt business       │  │
│  │              │  │                  │  │   models)            │  │
│  └──────────────┘  └──────────────────┘  └──────────────────────┘  │
│                                                                     │
│   Streams & Tasks (CDC) │ Dynamic Tables │ Data Sharing             │
└────────────────────────────┬────────────────────────────────────────┘
                             │
                             ▼
┌─────────────────────────────────────────────────────────────────────┐
│           dbt CORE (Transformations + Tests + Docs)                 │
│   Staging → Intermediate → Marts (star schema)                      │
└────────────────────────────┬────────────────────────────────────────┘
                             │
               ┌─────────────┴─────────────┐
               ▼                           ▼
     ┌──────────────────┐       ┌──────────────────────┐
     │  Looker / Tableau│       │  Snowflake Notebooks  │
     │  Power BI        │       │  (Ad-hoc Python EDA) │
     └──────────────────┘       └──────────────────────┘
```

---

## 📁 Repository Structure

```
snowflake-dbt-project/
│
├── models/
│   ├── staging/
│   │   ├── stg_shopify__orders.sql          # Shopify orders staging
│   │   ├── stg_shopify__customers.sql       # Shopify customers staging
│   │   ├── stg_postgres__inventory.sql      # Postgres inventory staging
│   │   ├── stg_salesforce__accounts.sql     # Salesforce accounts staging
│   │   └── _staging_sources.yml            # Source definitions & freshness
│   │
│   ├── intermediate/
│   │   ├── int_orders_enriched.sql          # Orders + customer join
│   │   ├── int_inventory_movements.sql      # Inventory delta calculations
│   │   └── int_revenue_daily.sql           # Daily revenue pre-aggregation
│   │
│   └── marts/
│       ├── finance/
│       │   ├── fct_revenue.sql              # Revenue fact table
│       │   ├── fct_returns.sql              # Returns fact table
│       │   └── dim_date.sql                # Date dimension
│       ├── marketing/
│       │   ├── fct_customer_orders.sql      # Customer order history
│       │   └── dim_customer.sql            # SCD Type 2 customer dimension
│       └── operations/
│           ├── fct_inventory_daily.sql      # Inventory snapshot
│           └── fct_fulfillment.sql          # Order fulfilment metrics
│
├── macros/
│   ├── generate_schema_name.sql            # Custom schema naming
│   ├── surrogate_key.sql                   # Surrogate key macro
│   ├── scd_type2.sql                       # SCD Type 2 generic macro
│   └── test_accepted_range.sql             # Custom data test macro
│
├── seeds/
│   ├── country_codes.csv
│   └── product_categories.csv
│
├── analyses/
│   └── revenue_cohort_analysis.sql
│
├── snowflake-setup/
│   ├── 01_warehouse_setup.sql              # Warehouses, resource monitors
│   ├── 02_database_schema_setup.sql        # DB / schema / role hierarchy
│   ├── 03_snowpipe_setup.sql               # Snowpipe configuration
│   ├── 04_streams_and_tasks.sql            # CDC streams & tasks
│   └── 05_dynamic_tables.sql               # Dynamic table definitions
│
├── dbt_project.yml
├── profiles.yml.example
└── packages.yml
```

---

## ⚡ Key Features

- **Snowpipe** auto-ingest for flat files dropped to S3/Azure Blob
- **Streams & Tasks** for CDC — only changed rows are processed downstream
- **Dynamic Tables** for declarative, auto-refreshing aggregations (no orchestration needed)
- **dbt** full model lineage, automated testing (not_null, unique, accepted_values, relationships)
- **SCD Type 2** implemented as a reusable dbt macro across multiple dimensions
- **dbt docs** — auto-generated data catalogue deployed to internal portal
- **Column-level tagging** with Snowflake Object Tags for PII governance
- **Resource monitors** and **query result cache** tuning to control costs

---

## 📊 Results

| Metric | Oracle Legacy | Snowflake + dbt |
|--------|--------------|-----------------|
| Batch window | 12 hours overnight | < 10 minutes continuous |
| Warehouse cost | $18K/month | $4.8K/month |
| dbt test pass rate | N/A | 99.4% |
| Time to add new model | 3 days (manual) | 4 hours (self-service) |
| Data freshness SLA | T+1 | T+10 minutes |

---

## 🚀 Getting Started

```bash
# Clone and set up
git clone https://github.com/donthula9908/snowflake-dbt-project.git
cd snowflake-dbt-project

# Install dbt
pip install dbt-snowflake

# Configure profile
cp profiles.yml.example ~/.dbt/profiles.yml
# Edit with your Snowflake account details

# Install dbt packages
dbt deps

# Run models
dbt run --select staging
dbt run --select marts

# Run tests
dbt test

# Generate docs
dbt docs generate && dbt docs serve
```

---

## 🔧 Tech Stack

| Component | Technology |
|-----------|-----------|
| Data Warehouse | Snowflake (Enterprise) |
| Transformation | dbt Core |
| Ingestion | Fivetran, Airbyte, Snowpipe |
| CDC | Snowflake Streams & Tasks |
| Declarative Refresh | Snowflake Dynamic Tables |
| Orchestration | Apache Airflow |
| Testing | dbt tests + custom macros |
| Documentation | dbt docs |
| CI/CD | GitHub Actions |
| IaC | Terraform (Snowflake provider) |
