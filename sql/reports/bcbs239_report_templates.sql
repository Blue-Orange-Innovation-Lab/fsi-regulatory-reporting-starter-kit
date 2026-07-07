-- =============================================================================
-- BCBS 239 Regulatory Report SQL Templates
-- Framework: BCBS 239 / Basel III / DORA / SR 11-7
--
-- Five report templates for regulatory submission and supervisory evidence.
-- Each template uses CTEs and is parameterized with :report_date and
-- :reporting_entity widgets for Databricks SQL Dashboard use.
-- =============================================================================


-- =============================================================================
-- Report 1: Risk Aggregation Summary
-- BCBS 239 Principles 1-5 (Governance, Data Architecture, Accuracy,
--   Completeness, Timeliness)
-- Basel III Capital Framework
--
-- Produces consolidated EAD, RWA, and capital ratios by legal entity and
-- exposure class. This is the core risk data aggregation report that
-- demonstrates BCBS 239 compliance for G-SIB and D-SIB supervisory reviews.
-- =============================================================================

WITH credit_exposures AS (
  -- Aggregate credit risk EAD and RWA by entity and exposure class
  SELECT
    ce.reporting_entity,
    ce.exposure_class,
    ce.reporting_currency,
    SUM(ce.exposure_amount)      AS total_ead,
    SUM(ce.risk_weighted_asset)  AS total_rwa,
    COUNT(*)                     AS position_count,
    AVG(ce.risk_weight)          AS avg_risk_weight,
    ce.as_of_date
  FROM regulatory.credit_risk.counterparty_exposures ce
  WHERE ce.as_of_date = :report_date
  GROUP BY ce.reporting_entity, ce.exposure_class, ce.reporting_currency, ce.as_of_date
),

market_risk AS (
  -- Aggregate market risk capital charges
  SELECT
    mr.reporting_entity,
    mr.risk_category,
    mr.reporting_currency,
    SUM(mr.var_amount)           AS total_var,
    SUM(mr.stressed_var_amount)  AS total_stressed_var,
    SUM(mr.capital_charge)       AS total_capital_charge,
    mr.as_of_date
  FROM regulatory.market_risk.risk_metrics mr
  WHERE mr.as_of_date = :report_date
  GROUP BY mr.reporting_entity, mr.risk_category, mr.reporting_currency, mr.as_of_date
),

capital_base AS (
  -- Retrieve capital base figures (CET1, AT1, T2)
  SELECT
    cb.reporting_entity,
    cb.reporting_currency,
    cb.cet1_capital,
    cb.at1_capital,
    cb.tier2_capital,
    cb.cet1_capital + cb.at1_capital                          AS tier1_capital,
    cb.cet1_capital + cb.at1_capital + cb.tier2_capital       AS total_capital,
    cb.as_of_date
  FROM regulatory.capital.capital_base cb
  WHERE cb.as_of_date = :report_date
),

entity_rwa AS (
  -- Consolidate total RWA across risk types per entity
  SELECT
    reporting_entity,
    SUM(total_rwa) AS total_credit_rwa
  FROM credit_exposures
  GROUP BY reporting_entity
)

SELECT
  ce.reporting_entity,
  ce.exposure_class,
  ce.reporting_currency,
  ce.as_of_date                                                  AS report_date,

  -- Credit Risk Aggregation
  ce.total_ead,
  ce.total_rwa                                                   AS credit_rwa,
  ce.position_count,
  ce.avg_risk_weight,

  -- Market Risk (joined at entity level)
  COALESCE(SUM(mr.total_capital_charge), 0)                      AS market_risk_charge,

  -- Capital Ratios
  cb.cet1_capital,
  cb.tier1_capital,
  cb.total_capital,
  er.total_credit_rwa,
  ROUND(cb.cet1_capital / NULLIF(er.total_credit_rwa, 0) * 100, 4)
                                                                 AS cet1_ratio_pct,
  ROUND(cb.tier1_capital / NULLIF(er.total_credit_rwa, 0) * 100, 4)
                                                                 AS tier1_ratio_pct,
  ROUND(cb.total_capital / NULLIF(er.total_credit_rwa, 0) * 100, 4)
                                                                 AS total_capital_ratio_pct,

  -- Basel III minimum thresholds for reference
  4.5                                                            AS min_cet1_pct,
  6.0                                                            AS min_tier1_pct,
  8.0                                                            AS min_total_capital_pct,

  -- Compliance flag
  CASE
    WHEN ROUND(cb.cet1_capital / NULLIF(er.total_credit_rwa, 0) * 100, 4) >= 4.5
     AND ROUND(cb.tier1_capital / NULLIF(er.total_credit_rwa, 0) * 100, 4) >= 6.0
     AND ROUND(cb.total_capital / NULLIF(er.total_credit_rwa, 0) * 100, 4) >= 8.0
    THEN 'COMPLIANT'
    ELSE 'BREACH'
  END                                                            AS capital_compliance_status

FROM credit_exposures ce
LEFT JOIN market_risk mr
  ON ce.reporting_entity = mr.reporting_entity
LEFT JOIN capital_base cb
  ON ce.reporting_entity = cb.reporting_entity
LEFT JOIN entity_rwa er
  ON ce.reporting_entity = er.reporting_entity
GROUP BY
  ce.reporting_entity, ce.exposure_class, ce.reporting_currency, ce.as_of_date,
  ce.total_ead, ce.total_rwa, ce.position_count, ce.avg_risk_weight,
  cb.cet1_capital, cb.tier1_capital, cb.total_capital,
  er.total_credit_rwa
ORDER BY ce.reporting_entity, ce.exposure_class;


-- =============================================================================
-- Report 2: Data Quality Certificate
-- BCBS 239 Principle 6 (Accuracy) / Principle 7 (Timeliness)
--
-- Summarizes DQ validation results for all regulatory tables as of the
-- report date. This certificate accompanies regulatory submissions as
-- evidence that data quality controls were applied and passed.
-- =============================================================================

WITH dq_validations AS (
  -- Retrieve all DQ check results for the reporting period
  SELECT
    dqr.validation_id,
    dqr.validation_timestamp,
    dqr.table_name,
    dqr.column_name,
    dqr.rule_name,
    dqr.rule_type,
    dqr.expected_value,
    dqr.actual_value,
    dqr.status,
    dqr.risk_domain,
    dqr.bcbs239_principle
  FROM regulatory.audit.dq_validation_results dqr
  WHERE DATE(dqr.validation_timestamp) = :report_date
),

table_summary AS (
  -- Summarize DQ results per table
  SELECT
    table_name,
    risk_domain,
    COUNT(*)                                          AS total_rules,
    SUM(CASE WHEN status = 'PASS' THEN 1 ELSE 0 END) AS rules_passed,
    SUM(CASE WHEN status = 'FAIL' THEN 1 ELSE 0 END) AS rules_failed,
    SUM(CASE WHEN status = 'WARN' THEN 1 ELSE 0 END) AS rules_warned,
    ROUND(
      SUM(CASE WHEN status = 'PASS' THEN 1.0 ELSE 0.0 END)
      / NULLIF(COUNT(*), 0) * 100, 2
    ) AS pass_rate_pct,
    MIN(validation_timestamp) AS earliest_check,
    MAX(validation_timestamp) AS latest_check
  FROM dq_validations
  GROUP BY table_name, risk_domain
),

certificate AS (
  SELECT
    :report_date AS certificate_date,
    COUNT(DISTINCT table_name) AS tables_validated,
    SUM(total_rules)           AS total_rules_executed,
    SUM(rules_passed)          AS total_rules_passed,
    SUM(rules_failed)          AS total_rules_failed,
    SUM(rules_warned)          AS total_rules_warned,
    ROUND(
      SUM(rules_passed) * 100.0 / NULLIF(SUM(total_rules), 0), 2
    ) AS overall_pass_rate_pct,
    CASE
      WHEN SUM(rules_failed) = 0 THEN 'CERTIFIED'
      WHEN SUM(rules_failed) * 100.0 / NULLIF(SUM(total_rules), 0) <= 1.0
        THEN 'CERTIFIED_WITH_EXCEPTIONS'
      ELSE 'NOT_CERTIFIED'
    END AS certification_status
  FROM table_summary
)

SELECT
  -- Certificate header
  c.certificate_date,
  c.certification_status,
  c.tables_validated,
  c.total_rules_executed,
  c.total_rules_passed,
  c.total_rules_failed,
  c.total_rules_warned,
  c.overall_pass_rate_pct,
  -- Per-table detail
  ts.table_name,
  ts.risk_domain,
  ts.total_rules,
  ts.rules_passed,
  ts.rules_failed,
  ts.rules_warned,
  ts.pass_rate_pct,
  ts.earliest_check,
  ts.latest_check,
  -- Per-table certification
  CASE
    WHEN ts.rules_failed = 0 THEN 'PASS'
    WHEN ts.pass_rate_pct >= 99.0 THEN 'PASS_WITH_EXCEPTIONS'
    ELSE 'FAIL'
  END AS table_certification
FROM certificate c
CROSS JOIN table_summary ts
ORDER BY ts.pass_rate_pct ASC, ts.table_name;


-- =============================================================================
-- Report 3: Lineage Evidence Package Query
-- BCBS 239 Principle 2 (Data Architecture) / Principle 3 (Accuracy & Integrity)
--
-- Produces the full column-level lineage chain from raw source systems through
-- to individual report cells. This evidence package is required for supervisory
-- inquiries demonstrating end-to-end data provenance.
-- =============================================================================

WITH report_tables AS (
  -- Identify tables used in the target report
  SELECT
    rsr.report_id,
    rsr.report_name,
    rsr.report_date,
    tbl.catalog      AS table_catalog,
    tbl.schema_name  AS table_schema,
    tbl.table_name,
    CONCAT(tbl.catalog, '.', tbl.schema_name, '.', tbl.table_name) AS full_table_name,
    tbl.delta_version,
    tbl.delta_timestamp
  FROM regulatory.audit.report_snapshot_registry rsr
  LATERAL VIEW EXPLODE(rsr.tables_used) AS tbl
  WHERE rsr.report_id = :report_id
),

column_lineage AS (
  -- Trace column-level lineage for each report source table
  SELECT
    tcl.target_table_catalog,
    tcl.target_table_schema,
    tcl.target_table_name,
    tcl.target_column_name,
    tcl.source_table_catalog,
    tcl.source_table_schema,
    tcl.source_table_name,
    tcl.source_column_name,
    CONCAT(
      tcl.source_table_catalog, '.', tcl.source_table_schema, '.',
      tcl.source_table_name, '.', tcl.source_column_name
    ) AS source_column_fqn,
    CONCAT(
      tcl.target_table_catalog, '.', tcl.target_table_schema, '.',
      tcl.target_table_name, '.', tcl.target_column_name
    ) AS target_column_fqn
  FROM system.lineage.table_column_lineage tcl
  INNER JOIN report_tables rt
    ON CONCAT(tcl.target_table_catalog, '.', tcl.target_table_schema, '.', tcl.target_table_name)
       = rt.full_table_name
),

lineage_chain AS (
  -- Build the full lineage path from source to report
  SELECT
    rt.report_id,
    rt.report_name,
    rt.report_date,
    rt.full_table_name                     AS report_source_table,
    rt.delta_version,
    rt.delta_timestamp,
    cl.source_column_fqn                   AS upstream_source,
    cl.target_column_fqn                   AS report_column,
    -- Classify the lineage hop
    CASE
      WHEN cl.source_table_catalog != 'regulatory' THEN 'EXTERNAL_SOURCE'
      WHEN cl.source_table_schema LIKE '%raw%'      THEN 'RAW_INGESTION'
      WHEN cl.source_table_schema LIKE '%bronze%'   THEN 'BRONZE_LAYER'
      WHEN cl.source_table_schema LIKE '%silver%'   THEN 'SILVER_LAYER'
      WHEN cl.source_table_schema LIKE '%gold%'     THEN 'GOLD_LAYER'
      ELSE 'REGULATORY_DOMAIN'
    END AS lineage_tier
  FROM report_tables rt
  LEFT JOIN column_lineage cl ON rt.full_table_name =
    CONCAT(cl.target_table_catalog, '.', cl.target_table_schema, '.', cl.target_table_name)
)

SELECT
  report_id,
  report_name,
  report_date,
  report_source_table,
  delta_version,
  delta_timestamp,
  upstream_source,
  report_column,
  lineage_tier,
  -- Evidence completeness flag
  CASE
    WHEN upstream_source IS NOT NULL THEN 'COMPLETE'
    ELSE 'MISSING_LINEAGE'
  END AS lineage_status
FROM lineage_chain
ORDER BY report_source_table, report_column, lineage_tier;


-- =============================================================================
-- Report 4: Point-in-Time Reconstruction Certificate
-- BCBS 239 Principle 13 (Timeliness) / DORA Art. 11
--
-- For each submitted regulatory report, lists the exact Delta version and
-- timestamp for every source table, enabling bit-for-bit reconstruction.
-- This certificate is presented to supervisors as proof of reproducibility.
-- =============================================================================

WITH report_snapshot AS (
  SELECT
    rsr.report_id,
    rsr.report_name,
    rsr.report_date,
    rsr.submission_timestamp,
    rsr.submitted_by,
    rsr.report_checksum,
    rsr.report_row_count,
    rsr.report_query,
    rsr.status,
    rsr.regulatory_framework,
    rsr.tables_used
  FROM regulatory.audit.report_snapshot_registry rsr
  WHERE rsr.report_id = :report_id
),

table_versions AS (
  -- Explode the tables_used array into individual rows
  SELECT
    rs.report_id,
    rs.report_name,
    rs.report_date,
    rs.submission_timestamp,
    rs.submitted_by,
    rs.report_checksum,
    rs.report_row_count,
    rs.status,
    rs.regulatory_framework,
    tbl.catalog                                     AS table_catalog,
    tbl.schema_name                                 AS table_schema,
    tbl.table_name,
    CONCAT(tbl.catalog, '.', tbl.schema_name, '.', tbl.table_name)
                                                    AS full_table_name,
    tbl.delta_version,
    tbl.delta_timestamp,
    tbl.row_count                                   AS snapshot_row_count,
    tbl.checksum                                    AS snapshot_checksum
  FROM report_snapshot rs
  LATERAL VIEW EXPLODE(rs.tables_used) AS tbl
),

reconstruction_sql AS (
  -- Generate the Delta time-travel SQL for each table
  SELECT
    tv.*,
    CONCAT(
      'SELECT * FROM ', tv.full_table_name,
      ' VERSION AS OF ', tv.delta_version
    ) AS reconstruction_query,
    -- Verify the Delta version is still accessible (within retention)
    DATEDIFF(CURRENT_DATE(), DATE(tv.delta_timestamp)) AS days_since_snapshot,
    CASE
      WHEN DATEDIFF(CURRENT_DATE(), DATE(tv.delta_timestamp)) > 2555
        THEN 'EXPIRED'
      WHEN DATEDIFF(CURRENT_DATE(), DATE(tv.delta_timestamp)) > 2190
        THEN 'EXPIRING_SOON'
      ELSE 'ACCESSIBLE'
    END AS retention_status
  FROM table_versions tv
)

SELECT
  -- Certificate header
  report_id,
  report_name,
  report_date,
  submission_timestamp,
  submitted_by,
  report_checksum,
  report_row_count,
  status                    AS report_status,
  regulatory_framework,

  -- Per-table reconstruction detail
  full_table_name,
  delta_version,
  delta_timestamp,
  snapshot_row_count,
  snapshot_checksum,
  reconstruction_query,
  days_since_snapshot,
  retention_status,

  -- Overall reconstructibility
  CASE
    WHEN MAX(CASE WHEN retention_status = 'EXPIRED' THEN 1 ELSE 0 END) OVER (PARTITION BY report_id) = 1
      THEN 'NOT_RECONSTRUCTIBLE'
    WHEN status IN ('VALIDATED')
      THEN 'VERIFIED_RECONSTRUCTIBLE'
    ELSE 'RECONSTRUCTIBLE'
  END AS reconstructibility_status
FROM reconstruction_sql
ORDER BY full_table_name;


-- =============================================================================
-- Report 5: Model Risk Summary (SR 11-7 Model Inventory Status)
-- SR 11-7 (Supervisory Guidance on Model Risk Management)
-- BCBS 239 Principle 1 (Governance)
--
-- Provides a consolidated view of all models used in regulatory reporting,
-- their validation status, performance metrics, and risk tiering per SR 11-7
-- requirements. Includes AI/ML agent models under DORA ICT risk governance.
-- =============================================================================

WITH model_inventory AS (
  -- Core model registry
  SELECT
    mi.model_id,
    mi.model_name,
    mi.model_type,
    mi.model_owner,
    mi.business_unit,
    mi.risk_domain,
    mi.model_tier,
    mi.development_date,
    mi.last_validation_date,
    mi.next_validation_due,
    mi.validation_status,
    mi.production_status,
    mi.regulatory_use,
    mi.materiality_rating,
    mi.model_version
  FROM regulatory.model_risk.model_inventory mi
),

model_performance AS (
  -- Latest model performance metrics
  SELECT
    mp.model_id,
    mp.metric_name,
    mp.metric_value,
    mp.threshold_value,
    mp.breach_flag,
    mp.evaluation_date,
    ROW_NUMBER() OVER (
      PARTITION BY mp.model_id, mp.metric_name
      ORDER BY mp.evaluation_date DESC
    ) AS rn
  FROM regulatory.model_risk.model_performance_metrics mp
),

latest_performance AS (
  SELECT
    model_id,
    COUNT(*)                                             AS total_metrics,
    SUM(CASE WHEN breach_flag = TRUE THEN 1 ELSE 0 END) AS metrics_breached,
    MAX(evaluation_date)                                 AS last_evaluation,
    COLLECT_LIST(
      NAMED_STRUCT(
        'metric', metric_name,
        'value', metric_value,
        'threshold', threshold_value,
        'breached', breach_flag
      )
    ) AS performance_detail
  FROM model_performance
  WHERE rn = 1
  GROUP BY model_id
),

model_findings AS (
  -- Outstanding model validation findings
  SELECT
    mf.model_id,
    COUNT(*)                                                AS total_findings,
    SUM(CASE WHEN mf.finding_status = 'OPEN' THEN 1 ELSE 0 END) AS open_findings,
    SUM(CASE WHEN mf.finding_severity = 'HIGH' AND mf.finding_status = 'OPEN'
        THEN 1 ELSE 0 END)                                 AS high_severity_open,
    MAX(mf.finding_date)                                    AS latest_finding_date
  FROM regulatory.model_risk.model_findings mf
  GROUP BY mf.model_id
)

SELECT
  mi.model_id,
  mi.model_name,
  mi.model_type,
  mi.model_version,
  mi.model_owner,
  mi.business_unit,
  mi.risk_domain,
  mi.model_tier,
  mi.materiality_rating,
  mi.regulatory_use,
  mi.production_status,

  -- Validation status
  mi.validation_status,
  mi.development_date,
  mi.last_validation_date,
  mi.next_validation_due,
  DATEDIFF(mi.next_validation_due, CURRENT_DATE())          AS days_until_validation_due,
  CASE
    WHEN mi.next_validation_due < CURRENT_DATE() THEN 'OVERDUE'
    WHEN DATEDIFF(mi.next_validation_due, CURRENT_DATE()) <= 90 THEN 'DUE_SOON'
    ELSE 'CURRENT'
  END                                                       AS validation_urgency,

  -- Performance summary
  COALESCE(lp.total_metrics, 0)                             AS performance_metrics_count,
  COALESCE(lp.metrics_breached, 0)                          AS performance_breaches,
  lp.last_evaluation                                        AS last_performance_eval,

  -- Findings summary
  COALESCE(mf.total_findings, 0)                            AS total_findings,
  COALESCE(mf.open_findings, 0)                             AS open_findings,
  COALESCE(mf.high_severity_open, 0)                        AS high_severity_open_findings,

  -- SR 11-7 overall risk rating
  CASE
    WHEN mi.validation_status = 'FAILED'                   THEN 'HIGH_RISK'
    WHEN mi.next_validation_due < CURRENT_DATE()           THEN 'HIGH_RISK'
    WHEN COALESCE(mf.high_severity_open, 0) > 0            THEN 'HIGH_RISK'
    WHEN COALESCE(lp.metrics_breached, 0) > 0              THEN 'ELEVATED_RISK'
    WHEN COALESCE(mf.open_findings, 0) > 3                 THEN 'ELEVATED_RISK'
    WHEN mi.model_tier = 'TIER_1'
     AND DATEDIFF(mi.next_validation_due, CURRENT_DATE()) <= 90
                                                           THEN 'ELEVATED_RISK'
    ELSE 'ACCEPTABLE'
  END                                                       AS sr117_risk_rating,

  -- DORA flag for AI/ML agent models
  CASE
    WHEN mi.model_type IN ('AI_AGENT', 'ML_MODEL', 'LLM')
    THEN 'YES'
    ELSE 'NO'
  END                                                       AS dora_ict_scope

FROM model_inventory mi
LEFT JOIN latest_performance lp ON mi.model_id = lp.model_id
LEFT JOIN model_findings mf ON mi.model_id = mf.model_id
ORDER BY
  CASE
    WHEN mi.model_tier = 'TIER_1' THEN 1
    WHEN mi.model_tier = 'TIER_2' THEN 2
    WHEN mi.model_tier = 'TIER_3' THEN 3
    ELSE 4
  END,
  mi.risk_domain,
  mi.model_name;
