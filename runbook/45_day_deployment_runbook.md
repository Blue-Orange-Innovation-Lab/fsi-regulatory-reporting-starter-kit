# 45-Day Deployment Runbook

**FSI Regulatory Reporting Starter Kit — Phased Implementation Guide**

This runbook provides a phase-by-phase deployment plan for implementing BCBS 239, DORA, and SR 11-7 compliance on Databricks using the FSI Regulatory Reporting Starter Kit.

---

## Pre-Engagement Assessment

Complete this questionnaire before starting deployment:

### Source System Inventory
- [ ] List all risk data source systems (core banking, market risk, liquidity, operational risk)
- [ ] Document current data flows and integration patterns (CDC, batch, API, Kafka)
- [ ] Identify source system owners and access procedures
- [ ] Catalog existing data quality controls and known issues

### Entity Hierarchy
- [ ] Document all legal entities in scope (solo and consolidated)
- [ ] Map the consolidation hierarchy (parent → subsidiary relationships)
- [ ] Identify intragroup exposure elimination rules
- [ ] Confirm minority interest treatment

### Regulatory Reporting
- [ ] List current regulatory reports and submission deadlines
- [ ] Document the current reporting process (manual steps, tools, people)
- [ ] Identify the target reporting frequency (daily, weekly, monthly, quarterly)
- [ ] Confirm regulatory jurisdictions (BCBS 239 scope, DORA applicability, SR 11-7 scope)

### Databricks Platform
- [ ] Confirm Unity Catalog is enabled and configured
- [ ] Confirm DLT / Lakeflow Declarative Pipelines license
- [ ] Confirm Agent Bricks access (optional for Phase 4)
- [ ] Identify the SQL Warehouse for dashboards
- [ ] Confirm workspace admin or catalog owner access

### Stakeholder Alignment
- [ ] Identify CRO / CDO sponsor
- [ ] Identify Risk Data team lead
- [ ] Identify IT/Platform team lead
- [ ] Schedule kickoff with all stakeholders

---

## Phase 1: Data Model Design + Source Connectivity + Bronze Pipelines
**Duration: Week 1–2 | Team: 1 SE + 0.5 SA**

### Week 1: Data Model and Source Connectivity

#### Day 1–2: Deploy Risk Data Model
- [ ] Create the `regulatory` catalog in Unity Catalog
- [ ] Run `sql/risk_models/credit_risk_model.sql` — creates credit risk schemas and tables
- [ ] Run `sql/risk_models/market_risk_model.sql` — creates market risk schemas and tables
- [ ] Run `sql/risk_models/liquidity_risk_model.sql` — creates liquidity risk schemas and tables
- [ ] Customize table schemas based on client's risk data dictionary
- [ ] Apply governance tags from `sql/risk_models/*.sql` ALTER TAG statements
- [ ] Verify all tables visible in Unity Catalog with correct ownership

#### Day 3–5: Configure Source System Connectivity
- [ ] Identify top 3 risk data sources (typically: core banking, market risk, reference data)
- [ ] Configure Lakeflow Connect for each source using patterns in `pipelines/ingestion/lakeflow_ingestion_config.py`:
  - [ ] Core banking CDC (PostgreSQL/Oracle) — daily credit exposure extracts
  - [ ] Market risk system — position-level data (Kafka for real-time, batch for end-of-day)
  - [ ] Reference data — entity hierarchy, counterparty master, currency rates
- [ ] Test connectivity to each source system
- [ ] Document source system SLAs (when data is available, expected volume)

### Week 2: Bronze Pipeline Deployment

#### Day 6–8: Deploy Bronze Ingestion Pipelines
- [ ] Deploy Bronze DLT pipeline from `pipelines/ingestion/lakeflow_ingestion_config.py`
- [ ] Configure schema enforcement rules for each source
- [ ] Enable PII detection for counterparty data
- [ ] Verify UC registration of all Bronze tables
- [ ] Confirm UC lineage origin nodes are populated

#### Day 9–10: Validate Bronze Layer
- [ ] Run control total comparison: source system record count vs. Bronze table count
- [ ] Verify schema enforcement catches malformed records
- [ ] Confirm Delta CDF is enabled on all Bronze tables
- [ ] Confirm 7-year log retention is configured
- [ ] Test point-in-time query via Delta time-travel on Bronze tables

**Phase 1 Exit Criteria:**
- [ ] All Bronze tables populated with source data
- [ ] UC lineage shows source → Bronze relationship
- [ ] Control totals match between source and Bronze (within 0.1% tolerance)
- [ ] All regulatory governance tags applied

---

## Phase 2: Silver Validation + BCBS 239 Quality Controls
**Duration: Week 2–3 | Team: 1 SE + 0.5 SA**

#### Day 10–12: Deploy BCBS 239 Data Quality Constraints
- [ ] Review `data_quality/bcbs239_constraints.py` — 24 pre-built constraints
- [ ] Customize constraint thresholds for client's risk profile:
  - [ ] Control total reconciliation tolerance (default: 0.1%)
  - [ ] Timeliness SLA (default: 2 hours post market close)
  - [ ] Exposure class valid values (may need client-specific additions)
- [ ] Deploy Silver DLT pipeline: `pipelines/quality/bcbs239_silver_validation.py`
- [ ] Verify WARN → DROP → FAIL escalation by medallion layer

#### Day 13–15: Control Total Reconciliation
- [ ] Configure `data_quality/reconciliation.py` with client's source system control total tables
- [ ] Run `validate_against_source_control_total()` for each risk domain
- [ ] Run `reconcile_consolidated_vs_solo()` if multi-entity scope
- [ ] Set up automated reconciliation job (daily, post-pipeline)
- [ ] Create reconciliation log table (`regulatory.audit.reconciliation_log`)

#### Day 15–16: UC Lineage Validation
- [ ] Query `system.lineage.table_lineage` — confirm Bronze → Silver lineage
- [ ] Query `system.lineage.column_lineage` — confirm column-level lineage for key risk metrics
- [ ] Document any lineage gaps (tables without upstream lineage)
- [ ] Resolve lineage gaps (may require DLT pipeline adjustments)

#### Day 16–17: DQ Dashboard Setup
- [ ] Import `sql/monitoring/compliance_dashboard.sql` into Databricks SQL
- [ ] Configure AI/BI Genie dashboard with Silver DQ metrics
- [ ] Import `sql/monitoring/alert_queries.sql`
- [ ] Configure alert destinations:
  - [ ] SLA breach → PagerDuty / critical Slack channel
  - [ ] DQ violation spike → Risk Data team email
  - [ ] Reconciliation failure → Risk Data team + CRO office

**Phase 2 Exit Criteria:**
- [ ] All 24 BCBS 239 DQ constraints active on Silver tables
- [ ] Control total reconciliation passing daily
- [ ] UC column-level lineage confirmed from source to Silver
- [ ] DQ dashboard live with alerts configured

---

## Phase 3: Gold Aggregation + Point-in-Time Toolkit
**Duration: Week 3–4 | Team: 1 SE + 0.5 SA**

#### Day 17–20: Deploy Risk Aggregation Pipelines
- [ ] Deploy credit risk aggregation: `pipelines/aggregation/credit_risk_aggregation.py`
  - [ ] Verify EAD calculation by exposure class
  - [ ] Verify RWA calculation (EAD × risk weight)
  - [ ] Verify capital ratio calculation (CET1 / total RWA)
  - [ ] Verify intragroup elimination (if multi-entity)
- [ ] Deploy market risk aggregation: `pipelines/aggregation/market_risk_aggregation.py`
  - [ ] Verify Greeks aggregation (position → book → entity)
  - [ ] Verify VaR calculation (99% 1-day, scaled to 10-day)
- [ ] Deploy liquidity risk aggregation: `pipelines/aggregation/liquidity_risk_aggregation.py`
  - [ ] Verify LCR calculation (HQLA / net outflows)
  - [ ] Verify NSFR calculation (ASF / RSF)
  - [ ] Verify HQLA haircuts by category

#### Day 20–22: Point-in-Time Reproducibility
- [ ] Deploy `reproducibility/point_in_time_toolkit.py`
- [ ] Create report snapshot registry table
- [ ] Test `reproduce_report()` — reconstruct 3 prior reporting dates
- [ ] Test `generate_evidence_package()` — produce supervisor evidence for a past report
- [ ] Test `validate_reproducibility()` — confirm bit-for-bit reproduction
- [ ] Document the reproduction process for the client's compliance team

#### Day 22–24: Compliance Monitoring Dashboard
- [ ] Extend AI/BI Genie dashboard with Gold-layer metrics:
  - [ ] Pipeline SLA compliance (Principle 11)
  - [ ] Report generation history (Principle 13)
  - [ ] Control total reconciliation trends
  - [ ] Lineage coverage metrics (% with full UC lineage)
- [ ] Configure SLA alerts for Gold pipeline completion

**Phase 3 Exit Criteria:**
- [ ] All three risk aggregation pipelines producing Gold metrics
- [ ] Point-in-time reproducibility tested for 3 prior dates
- [ ] Compliance dashboard live with SLA monitoring
- [ ] UC column-level lineage confirmed from source to Gold to report

---

## Phase 4: SR 11-7 Framework + DORA Monitoring + Agent Bricks
**Duration: Week 4–5 | Team: 1 SE + 0.5 SA**

#### Day 24–27: SR 11-7 Model Risk Documentation
- [ ] Deploy `sr11_7/model_documentation_framework.py`
- [ ] Register existing production models in the SR 11-7 inventory
- [ ] Set up model performance monitoring via `sr11_7/model_performance_monitor.py`
- [ ] Generate model cards for each registered model
- [ ] Configure validation due date alerts (30-day warning)
- [ ] Set up model access audit trail (system.access.audit integration)

#### Day 27–30: DORA ICT Resilience Monitoring
- [ ] Deploy `dora/ict_resilience_monitor.py`
- [ ] Configure monitoring thresholds for:
  - [ ] Cluster availability (target: 99.9%)
  - [ ] Job failure rate threshold
  - [ ] Access anomaly detection sensitivity
- [ ] Test incident severity classification (DORA Article 18)
- [ ] Test incident report generation (4-hour initial, 72-hour detailed)
- [ ] Create DORA resilience metrics table and backfill historical data

#### Day 30–33: Agent Bricks Compliance Agents (Optional)
- [ ] Deploy `agents/bcbs239_compliance_agent.py` — self-healing pipeline agent
  - [ ] Configure known failure pattern remediations
  - [ ] Set up explicit human approval gates for production table modifications
  - [ ] Test with simulated pipeline failures
- [ ] Deploy `agents/dora_ict_agent.py` — DORA resilience monitor agent
  - [ ] Configure 15-minute monitoring schedule
  - [ ] Test with simulated ICT incidents
- [ ] Review first 7 days of agent activity before reducing oversight
- [ ] Set up agent action audit trail (`regulatory.audit.agent_compliance_actions`)

**Phase 4 Exit Criteria:**
- [ ] SR 11-7 model inventory populated with all production models
- [ ] DORA ICT monitoring operational with incident classification
- [ ] Agent Bricks agents deployed with human approval gates confirmed
- [ ] All agent actions logged to immutable audit trail

---

## Phase 5: Report Export + Handoff + Documentation
**Duration: Week 5–6 | Team: 1 SA**

#### Day 33–36: Regulatory Report Templates
- [ ] Configure `sql/reports/bcbs239_report_templates.sql` for client's report formats
- [ ] Test all 5 report templates:
  - [ ] Risk aggregation summary (consolidated EAD, RWA, capital ratios)
  - [ ] Data quality certificate (DQ validation results for supervisors)
  - [ ] Lineage evidence package (source-to-report column lineage)
  - [ ] Point-in-time reconstruction certificate (Delta versions + timestamps)
  - [ ] Model risk summary (SR 11-7 inventory status)
- [ ] Configure scheduled PDF/CSV export via Databricks SQL
- [ ] Set up Delta Sharing for supervisory data access (if applicable, Preview)

#### Day 36–40: Documentation and Handoff
- [ ] Complete Brickbuilder lighthouse documentation:
  - [ ] Architecture diagram with client-specific customizations
  - [ ] Data flow documentation (source → Bronze → Silver → Gold → Report)
  - [ ] UC governance taxonomy documentation
  - [ ] Alert runbook (who gets paged, escalation path)
  - [ ] Agent oversight procedures
- [ ] Client risk data team enablement session (2 hours):
  - [ ] Dashboard walkthrough
  - [ ] Alert response procedures
  - [ ] Report generation and export
  - [ ] Point-in-time reproduction procedures
  - [ ] Agent monitoring and approval procedures

#### Day 40–45: Validation and Go-Live
- [ ] End-to-end pipeline test (source → Bronze → Silver → Gold → Report)
- [ ] Supervisor evidence package dry run
- [ ] Performance baseline: pipeline duration, DQ violation rate, reconciliation accuracy
- [ ] Go-live with production data
- [ ] 5-day monitoring period with daily check-ins

**Phase 5 Exit Criteria:**
- [ ] All regulatory reports generating successfully
- [ ] Client team trained on dashboard, alerts, and procedures
- [ ] Brickbuilder documentation complete
- [ ] Production pipeline running for 5+ days with no critical issues

---

## Post-Deployment: Ongoing Operations

### Daily
- Monitor compliance dashboard for SLA breaches and DQ violations
- Review Agent Bricks escalations (if deployed)
- Verify control total reconciliation passes

### Weekly
- Review DQ violation trends
- Check SR 11-7 model validation due dates
- Review DORA resilience metrics

### Monthly
- Generate regulatory report package for supervisors
- Review and update DQ constraint thresholds
- Agent Bricks performance review (first 90 days)

### Quarterly
- Point-in-time reproducibility test (reproduce prior quarter report)
- Supervisor evidence package generation
- Review and update entity hierarchy and consolidation rules
- UC lineage coverage audit
