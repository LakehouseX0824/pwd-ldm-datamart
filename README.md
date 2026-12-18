# PWD Learning & Development DataMart

A medallion-architecture data platform for Learning & Development analytics on Databricks.

> **Implementation note:** The catalog, schema, and initial Delta table structures have been provisioned. Source contracts, mappings, KPI definitions, and business rules still need validation before production ingestion and transformations are enabled.

## Architecture

| Layer | Catalog | Responsibility |
|---|---|---|
| Bronze | `pwd_ldm_bronze` | Raw source landing for batch, streaming, and CDC; ingestion metadata and watermarks |
| Silver | `pwd_ldm_silver` | Staging, standardization, data quality, deduplication, CDC application, and conformed core data |
| Gold | `pwd_ldm_gold` | Business dimensions, facts, aggregates, KPI snapshots, and serving objects |

### Bronze schemas
- `cornerstone` — raw Cornerstone-oriented source landing tables (confirm source system and extract contracts)
- `batch` — batch landing
- `streaming` — streaming landing
- `cdc` — change-event landing
- `control` — ingestion run log and watermarks

### Silver schemas
- `staging` — source-aligned staging tables
- `core` — conformed dimensions and facts
- `quality` — rejected records and data-quality outcomes
- `control` — pipeline execution metadata

### Gold schemas
- `dimensions` — business dimensions
- `facts` — analytical fact tables
- `aggregates` — pre-aggregated learning metrics
- `kpis` — KPI snapshots
- `serving` — dashboard and application serving objects

## Initial data model

The initial table structures cover employees, courses, learning enrollments, credit transactions, CDC events, ingestion control, staging, rejected records, core dimensions/facts, Gold dimensions/facts, monthly employee learning aggregates, and KPI snapshots.

## Engineering principles

- Preserve raw source data in Bronze.
- Make ingestion idempotent and track source watermarks.
- Validate and quarantine invalid records before promoting data.
- Implement CDC and SCD behavior only after source keys and change semantics are confirmed.
- Keep transformations parameterized and environment-aware.
- Define KPI calculations with business owners before publishing Gold metrics.
- Apply Unity Catalog permissions using least privilege.
- Add pipeline observability, reconciliation, and automated tests before production release.

## Next implementation gates

1. Confirm the meaning of PWD, source systems, and the Cornerstone source contract.
2. Confirm source entities, primary keys, update/delete semantics, and refresh cadence.
3. Approve employee, course, enrollment, and credit business rules.
4. Implement Bronze ingestion and replay controls.
5. Implement Silver standardization, quality checks, CDC, and SCD logic.
6. Implement Gold metrics and validate KPI definitions.
7. Add orchestration, monitoring, CI/CD, and dashboard serving.

## Current status

- [x] Bronze, Silver, and Gold catalogs created in the Databricks workspace.
- [x] Initial schemas created across all three layers.
- [x] Initial Delta table structures created.
- [ ] Source ingestion pipelines and schedules.
- [ ] Bronze-to-Silver and Silver-to-Gold transformations.
- [ ] Approved data-quality rules and KPI calculations.
- [ ] Automated tests, orchestration, monitoring, and deployment.

## Databricks catalogs

- `pwd_ldm_bronze`
- `pwd_ldm_silver`
- `pwd_ldm_gold`
