# FSI Regulatory Reporting Starter Kit

**A production-ready BCBS 239, DORA & SR 11-7 regulatory reporting framework for Databricks using 100% native tooling.**

Deploy automated risk data aggregation pipelines, compliance monitoring dashboards, and point-in-time report reproducibility across your Databricks Lakehouse in 45 days — no third-party SaaS required.

Built by [Blue Orange Digital](https://blueorangedigital.com) as a [Databricks Brickbuilder Accelerator](https://www.databricks.com/partners/consulting-and-si/partner-solutions).

---

## What's Included

| Component | Description | Location |
|---|---|---|
| **Risk Data Model Templates** | Unity Catalog-registered Delta table schemas for Credit Risk, Market Risk, Liquidity Risk, SR 11-7 Model Inventory, and DORA ICT Incident Log | `sql/risk_models/` |
| **Lakeflow Ingestion Pipeline Kit** | Bronze DLT pipelines for 5 common risk system ingestion patterns (CDC, Kafka, REST, batch, managed connectors) | `pipelines/ingestion/` |
| **BCBS 239 Data Quality Constraint Library** | 24 pre-built DLT quality constraints mapped to all 13 BCBS 239 principles with WARN → DROP → FAIL escalation | `data_quality/` |
| **Risk Aggregation Pipeline Templates** | Gold-layer DLT pipelines for credit risk (EAD/RWA/capital ratios), market risk (VaR/Greeks), and liquidity risk (LCR/NSFR) | `pipelines/aggregation/` |
| **Point-in-Time Reproducibility Toolkit** | Delta time-travel report reconstruction, snapshot registry, and supervisor evidence package generator | `reproducibility/` |
| **BCBS 239 Compliance Dashboard** | AI/BI Genie dashboard queries: pipeline SLA, DQ violation rates, lineage coverage, report history, reconciliation trends | `sql/monitoring/` |
| **SR 11-7 Model Risk Framework** | UC-backed model inventory, validation tracking, model cards, and Lakehouse Monitoring integration | `sr11_7/` |
| **DORA ICT Resilience Monitoring** | DORA Article 17/18 incident monitoring, severity classification, and incident report generation | `dora/` |
| **Agent Bricks Compliance Agents** | Self-healing BCBS 239 pipeline agent and DORA ICT resilience monitor agent | `agents/` |
| **Regulatory Report Templates** | 5 supervisory report SQL templates (risk summary, DQ certificate, lineage evidence, PIT certificate, model risk) | `sql/reports/` |
| **45-Day Deployment Runbook** | Phase-by-phase implementation guide with pre-engagement assessment questionnaire | `runbook/` |

## Regulatory Coverage

| Framework | What It Requires | How This Kit Delivers |
|---|---|---|
| **BCBS 239** (Risk Data Aggregation & Reporting) | Automated, traceable, reproducible risk data aggregation across all risk domains | Medallion pipeline (Bronze→Silver→Gold) with DQ constraints, UC lineage, Delta time-travel |
| **DORA** (Digital Operational Resilience Act) | ICT risk monitoring, incident classification, resilience reporting | System Tables monitoring, Article 17/18 incident reports, Agent Bricks resilience monitor |
| **SR 11-7** (Model Risk Management) | Model inventory, validation records, performance monitoring, audit trail | UC model registry integration, Lakehouse Monitoring, structured model cards |

## Architecture

```
╔══════════════════════════════════════════════════════════════════════════════╗
║  SOURCE RISK SYSTEMS                                                        ║
║  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐   ║
║  │ Core Banking  │  │ Market Risk   │  │ Liquidity    │  │ Ops Risk     │   ║
║  │ (Credit/Loans)│  │ (Positions)   │  │ (LCR/NSFR)   │  │ (Fraud/AML)  │   ║
║  └──────┬───────┘  └──────┬───────┘  └──────┬───────┘  └──────┬───────┘   ║
╚═════════╪══════════════════╪══════════════════╪══════════════════╪══════════╝
          │  Lakeflow Connect (CDC, Kafka, REST, Batch)          │
          ▼                  ▼                  ▼                  ▼
╔══════════════════════════════════════════════════════════════════════════════╗
║  BRONZE — Raw Risk Data (pipelines/ingestion/)                              ║
║  Immutable, UC-registered, 7-year retention, schema enforcement             ║
╚══════════════════════════════════════════════════════════════════════════════╝
          │
          ▼
╔══════════════════════════════════════════════════════════════════════════════╗
║  SILVER — Validated Risk Data (data_quality/ + pipelines/quality/)          ║
║  ┌────────────────────────────────────────────────────────────────────┐    ║
║  │  24 BCBS 239 DQ Constraints (Principles 2, 6, 7, 8, 10, 11)       │    ║
║  │  Control total reconciliation │ Timeliness SLA │ Cross-entity check │    ║
║  └────────────────────────────────────────────────────────────────────┘    ║
╚══════════════════════════════════════════════════════════════════════════════╝
          │
          ▼
╔══════════════════════════════════════════════════════════════════════════════╗
║  GOLD — Risk Aggregation (pipelines/aggregation/)                           ║
║  ┌──────────────────┐  ┌──────────────────┐  ┌────────────────────┐       ║
║  │ Credit Risk       │  │ Market Risk       │  │ Liquidity Risk     │       ║
║  │ EAD → RWA →       │  │ Greeks → VaR →    │  │ Cash flows →       │       ║
║  │ Capital ratios     │  │ Stressed VaR      │  │ LCR, NSFR          │       ║
║  └──────────────────┘  └──────────────────┘  └────────────────────┘       ║
║  Point-in-time snapshots (Delta time-travel) │ Column-level UC lineage     ║
╚══════════════════════════════════════════════════════════════════════════════╝
          │
          ▼
╔══════════════════════════════════════════════════════════════════════════════╗
║  REGULATORY REPORTING (sql/reports/)                                        ║
║  BCBS 239 reports │ DORA ICT reports │ SR 11-7 model docs                  ║
║  AI/BI Genie dashboard │ Scheduled PDF/CSV export │ Delta Sharing          ║
╚══════════════════════════════════════════════════════════════════════════════╝
          │
          ▼
╔══════════════════════════════════════════════════════════════════════════════╗
║  AGENTIC COMPLIANCE (agents/)                                               ║
║  ┌─────────────────────────────┐  ┌────────────────────────────────────┐  ║
║  │ BCBS 239 Self-Healing Agent  │  │ DORA ICT Resilience Monitor Agent  │  ║
║  │ Detect → Trace → Remediate   │  │ Monitor → Classify → Report        │  ║
║  └─────────────────────────────┘  └────────────────────────────────────┘  ║
║  All actions logged to regulatory.audit (immutable, 7-year retention)      ║
╚══════════════════════════════════════════════════════════════════════════════╝
```

## Prerequisites

- Databricks workspace with **Unity Catalog** enabled
- **Lakeflow Declarative Pipelines** (DLT) license
- **Databricks SQL** warehouse for dashboards and alerts
- **Agent Bricks** access (for compliance agents — optional for initial deployment)
- Workspace admin or catalog owner access
- Databricks CLI >= 0.230.0 (for DAB deployment)

## Quick Start

### 1. Clone into your Databricks workspace

```
Repos → Add Repo → https://github.com/Blue-Orange-Innovation-Lab/fsi-regulatory-reporting-starter-kit
```

### 2. Deploy the risk data model

Run the SQL DDL scripts in `sql/risk_models/` to create the regulatory catalog and all risk domain schemas:

```sql
-- Execute in order:
-- 1. sql/risk_models/credit_risk_model.sql
-- 2. sql/risk_models/market_risk_model.sql
-- 3. sql/risk_models/liquidity_risk_model.sql
-- 4. sql/risk_models/sr11_7_model_inventory.sql
-- 5. sql/risk_models/dora_incident_log.sql
```

### 3. Configure and deploy ingestion pipelines

Open `pipelines/ingestion/lakeflow_ingestion_config.py`, set your source system connection parameters, and create the DLT pipeline.

### 4. Deploy BCBS 239 data quality validation

Attach `pipelines/quality/bcbs239_silver_validation.py` to your Silver-layer DLT pipeline. Customize constraint thresholds in `data_quality/bcbs239_constraints.py`.

### 5. Deploy risk aggregation pipelines

Run the three aggregation pipeline notebooks in `pipelines/aggregation/`. Each produces Gold-layer regulatory metrics.

### 6. Set up the compliance dashboard

Import `sql/monitoring/compliance_dashboard.sql` and `sql/monitoring/alert_queries.sql` into Databricks SQL. Configure alert destinations (Slack, email, PagerDuty).

### 7. Follow the 45-day runbook

See `runbook/45_day_deployment_runbook.md` for the complete deployment playbook.

### Deploy via Databricks Asset Bundles

```bash
# Validate the bundle
databricks bundle validate

# Deploy to dev
databricks bundle deploy -t dev

# Deploy to production
databricks bundle deploy -t prod
```

## Related Accelerators

| Accelerator | Connection |
|---|---|
| [Enterprise LLMOps Starter Kit](https://github.com/Blue-Orange-Innovation-Lab/enterprise-llmops-starter-kit) | GenAI models for compliance automation share UC model registry. SR 11-7 covers classical risk models; LLMOps covers GenAI models. |
| [Lakehouse FinOps Starter Kit](https://github.com/Blue-Orange-Innovation-Lab/lakehouse-finops-starter-kit) | Regulatory compute cost tracking. "Cost per regulatory report" via system.billing.usage integration. |
| [Data Quality & Observability Starter Kit](https://github.com/Blue-Orange-Innovation-Lab/databricks-dq-observability-starter-kit) | BCBS 239 DQ constraints extend the DQ Starter Kit taxonomy. Single monitoring dashboard for operational + regulatory data quality. |
| [Databricks GenAI Accelerator](https://github.com/Blue-Orange-Innovation-Lab/databricks-genai-accelerator) | Agent Bricks compliance agents build on GenAI framework patterns. |

## Stack

- **Unity Catalog** — Lineage, governance tags, ABAC, model registry
- **Delta Lake** — Time-travel reproducibility, CDF, 7-year retention
- **Lakeflow Declarative Pipelines** — DQ constraints, medallion enforcement
- **Lakeflow Connect** — Source system ingestion (CDC, Kafka, REST)
- **Lakeflow Jobs** — Pipeline orchestration and SLA enforcement
- **Agent Bricks** — Self-healing pipeline and DORA resilience agents
- **AI/BI Genie** — Compliance monitoring dashboard
- **Databricks SQL** — Report generation and alert queries
- **Lakehouse Monitoring** — Model performance drift detection (SR 11-7)
- **System Tables** — Audit trail, job history, lineage, access logs

No third-party SaaS dependencies. 100% native Databricks tooling.

## License

[MIT](LICENSE)
