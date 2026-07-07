-- =============================================================================
-- BCBS 239 Compliance Status Dashboard
-- Framework: BCBS 239 / DORA / SR 11-7
-- Target: Databricks AI/BI Genie Dashboard
--
-- This file contains five standalone SQL queries, each designed as a widget
-- in the compliance monitoring dashboard. All queries use CTEs for clarity
-- and reference system tables, Unity Catalog metadata, and the regulatory
-- audit schema.
-- =============================================================================


-- =============================================================================
-- 1. Pipeline SLA Compliance (BCBS 239 Principle 11 -- Reporting)
-- =============================================================================
-- Principle 11 requires banks to produce risk reports within agreed timeframes.
-- SLA rule: regulatory data must be available within 2 hours of 17:00 market
-- close (i.e., by 19:00 UTC on each business day).
--
-- Source: system.lakeflow.job_run_timeline (Databricks system table)
-- =============================================================================

WITH sla_window AS (
  -- Define the SLA target: data available by 19:00 UTC (17:00 + 2hr buffer)
  SELECT
    DATE(period_start_time) AS business_date,
    CAST(CONCAT(DATE(period_start_time), ' 19:00:00') AS TIMESTAMP) AS sla_deadline
  FROM system.lakeflow.job_run_timeline
  WHERE period_start_time >= DATEADD(DAY, -90, CURRENT_DATE())
  GROUP BY DATE(period_start_time)
),

pipeline_runs AS (
  -- Get the completion time for each regulatory pipeline run
  SELECT
    jrt.job_id,
    jrt.run_id,
    jrt.job_name,
    DATE(jrt.period_start_time)     AS business_date,
    jrt.period_start_time           AS run_start,
    jrt.period_end_time             AS run_end,
    jrt.result_state,
    CASE
      WHEN jrt.result_state = 'SUCCESS'
       AND jrt.period_end_time IS NOT NULL
      THEN jrt.period_end_time
      ELSE NULL
    END AS completion_time
  FROM system.lakeflow.job_run_timeline jrt
  WHERE jrt.period_start_time >= DATEADD(DAY, -90, CURRENT_DATE())
    -- Filter to regulatory pipelines (convention: job names contain 'regulatory' or 'reg_')
    AND (LOWER(jrt.job_name) LIKE '%regulatory%' OR LOWER(jrt.job_name) LIKE '%reg_%')
),

sla_evaluation AS (
  -- Evaluate each pipeline run against the SLA deadline
  SELECT
    pr.job_id,
    pr.run_id,
    pr.job_name,
    pr.business_date,
    pr.run_start,
    pr.completion_time,
    sw.sla_deadline,
    pr.result_state,
    CASE
      WHEN pr.result_state != 'SUCCESS'                  THEN 'FAILED'
      WHEN pr.completion_time IS NULL                     THEN 'INCOMPLETE'
      WHEN pr.completion_time <= sw.sla_deadline          THEN 'MET'
      ELSE                                                     'BREACHED'
    END AS sla_status,
    CASE
      WHEN pr.completion_time IS NOT NULL AND sw.sla_deadline IS NOT NULL
      THEN TIMESTAMPDIFF(MINUTE, pr.completion_time, sw.sla_deadline)
      ELSE NULL
    END AS minutes_to_deadline
  FROM pipeline_runs pr
  LEFT JOIN sla_window sw ON pr.business_date = sw.business_date
)

SELECT
  business_date,
  job_name,
  sla_status,
  result_state,
  run_start,
  completion_time,
  sla_deadline,
  minutes_to_deadline,
  -- Summary metrics for dashboard tiles
  COUNT(*) OVER (PARTITION BY business_date)                                             AS total_runs,
  SUM(CASE WHEN sla_status = 'MET' THEN 1 ELSE 0 END) OVER (PARTITION BY business_date) AS runs_met_sla,
  ROUND(
    SUM(CASE WHEN sla_status = 'MET' THEN 1.0 ELSE 0.0 END) OVER (PARTITION BY business_date)
    / NULLIF(COUNT(*) OVER (PARTITION BY business_date), 0) * 100, 2
  ) AS sla_compliance_pct
FROM sla_evaluation
ORDER BY business_date DESC, job_name;


-- =============================================================================
-- 2. Data Quality Violation Rates by Risk Domain (BCBS 239 Principles 6 & 7)
-- =============================================================================
-- Principle 6 (Accuracy): data must be accurate, reliable, and free from error.
-- Principle 7 (Timeliness): data must be available within agreed timeframes.
--
-- Source: system.quality.table_quality_metrics (Databricks Lakehouse Monitoring)
-- =============================================================================

WITH dq_metrics AS (
  -- Pull DQ validation results from Lakehouse Monitoring
  SELECT
    tqm.catalog_name,
    tqm.schema_name,
    tqm.table_name,
    tqm.column_name,
    tqm.metric_name,
    tqm.metric_value,
    tqm.window_start,
    tqm.window_end,
    -- Map schemas to risk domains
    CASE
      WHEN tqm.schema_name LIKE '%credit%'     THEN 'Credit Risk'
      WHEN tqm.schema_name LIKE '%market%'      THEN 'Market Risk'
      WHEN tqm.schema_name LIKE '%liquidity%'   THEN 'Liquidity Risk'
      WHEN tqm.schema_name LIKE '%operational%' THEN 'Operational Risk'
      ELSE 'Other'
    END AS risk_domain
  FROM system.quality.table_quality_metrics tqm
  WHERE tqm.catalog_name = 'regulatory'
    AND tqm.window_start >= DATEADD(DAY, -30, CURRENT_DATE())
),

violation_rates AS (
  -- Calculate violation rates per risk domain and metric type
  SELECT
    risk_domain,
    metric_name,
    CONCAT(catalog_name, '.', schema_name, '.', table_name) AS full_table_name,
    COUNT(*)                                                             AS total_checks,
    SUM(CASE WHEN metric_value = 0 THEN 1 ELSE 0 END)                   AS violations,
    ROUND(
      SUM(CASE WHEN metric_value = 0 THEN 1.0 ELSE 0.0 END)
      / NULLIF(COUNT(*), 0) * 100, 2
    ) AS violation_rate_pct,
    MIN(window_start) AS period_start,
    MAX(window_end)   AS period_end
  FROM dq_metrics
  GROUP BY risk_domain, metric_name, catalog_name, schema_name, table_name
)

SELECT
  risk_domain,
  full_table_name,
  metric_name,
  total_checks,
  violations,
  violation_rate_pct,
  period_start,
  period_end,
  -- BCBS 239 Principle 6 threshold: violation rate must be < 1%
  CASE
    WHEN violation_rate_pct > 5.0 THEN 'CRITICAL'
    WHEN violation_rate_pct > 1.0 THEN 'WARNING'
    ELSE                               'COMPLIANT'
  END AS compliance_status
FROM violation_rates
ORDER BY violation_rate_pct DESC, risk_domain;


-- =============================================================================
-- 3. Lineage Coverage Metrics (BCBS 239 Principles 2 & 3)
-- =============================================================================
-- Principle 2 (Data Architecture & IT Infrastructure): banks should maintain
--   a data architecture that fully supports risk data aggregation.
-- Principle 3 (Accuracy & Integrity): data should have complete lineage.
--
-- Measures: % of regulatory tables with full column-level UC lineage
-- Source: system.information_schema (Unity Catalog metadata)
-- =============================================================================

WITH regulatory_tables AS (
  -- Enumerate all tables in the regulatory catalog
  SELECT
    t.table_catalog,
    t.table_schema,
    t.table_name,
    CONCAT(t.table_catalog, '.', t.table_schema, '.', t.table_name) AS full_table_name,
    t.table_type,
    t.created AS table_created,
    t.last_altered AS table_last_altered
  FROM system.information_schema.tables t
  WHERE t.table_catalog = 'regulatory'
    AND t.table_type = 'MANAGED'
),

table_columns AS (
  -- Count columns per table
  SELECT
    CONCAT(c.table_catalog, '.', c.table_schema, '.', c.table_name) AS full_table_name,
    COUNT(*) AS total_columns
  FROM system.information_schema.columns c
  WHERE c.table_catalog = 'regulatory'
  GROUP BY c.table_catalog, c.table_schema, c.table_name
),

lineage_coverage AS (
  -- Check lineage availability via table/column lineage system tables
  -- Tables with at least one upstream lineage entry are considered "covered"
  SELECT
    target_table_full_name AS full_table_name,
    COUNT(DISTINCT target_column_name) AS columns_with_lineage
  FROM system.lineage.table_column_lineage
  WHERE target_table_catalog = 'regulatory'
  GROUP BY target_table_full_name
)

SELECT
  rt.full_table_name,
  rt.table_schema                                  AS risk_domain,
  rt.table_created,
  rt.table_last_altered,
  COALESCE(tc.total_columns, 0)                    AS total_columns,
  COALESCE(lc.columns_with_lineage, 0)             AS columns_with_lineage,
  CASE
    WHEN lc.columns_with_lineage IS NOT NULL THEN 'YES'
    ELSE 'NO'
  END                                              AS has_lineage,
  ROUND(
    COALESCE(lc.columns_with_lineage, 0) * 100.0
    / NULLIF(tc.total_columns, 0), 2
  )                                                AS lineage_coverage_pct,
  -- Summary metrics for dashboard header
  COUNT(*) OVER ()                                 AS total_regulatory_tables,
  SUM(CASE WHEN lc.columns_with_lineage IS NOT NULL THEN 1 ELSE 0 END) OVER ()
                                                   AS tables_with_lineage,
  ROUND(
    SUM(CASE WHEN lc.columns_with_lineage IS NOT NULL THEN 1.0 ELSE 0.0 END) OVER ()
    / NULLIF(COUNT(*) OVER (), 0) * 100, 2
  )                                                AS overall_lineage_coverage_pct
FROM regulatory_tables rt
LEFT JOIN table_columns tc ON rt.full_table_name = tc.full_table_name
LEFT JOIN lineage_coverage lc ON rt.full_table_name = lc.full_table_name
ORDER BY lineage_coverage_pct ASC NULLS FIRST, rt.full_table_name;


-- =============================================================================
-- 4. Report Generation History (BCBS 239 Principle 13 -- Timeliness)
-- =============================================================================
-- Principle 13 requires banks to be able to generate reports on an ad-hoc
-- basis and to provide data to supervisors within agreed timeframes.
--
-- Source: regulatory.audit.report_snapshot_registry
-- =============================================================================

WITH report_history AS (
  SELECT
    rsr.report_id,
    rsr.report_name,
    rsr.report_date,
    rsr.submission_timestamp,
    rsr.submitted_by,
    rsr.regulatory_framework,
    rsr.status,
    rsr.report_row_count,
    rsr.report_checksum,
    rsr.dq_validation_id,
    SIZE(rsr.tables_used)                          AS source_table_count,
    -- Calculate time from report date to submission
    TIMESTAMPDIFF(
      HOUR,
      CAST(rsr.report_date AS TIMESTAMP),
      rsr.submission_timestamp
    )                                              AS hours_to_submission
  FROM regulatory.audit.report_snapshot_registry rsr
  WHERE rsr.report_date >= DATEADD(MONTH, -12, CURRENT_DATE())
),

report_validation AS (
  -- Check reproducibility validation status
  SELECT
    rh.*,
    CASE
      WHEN rh.status = 'VALIDATED'         THEN 'Reproducibility Confirmed'
      WHEN rh.status = 'VALIDATION_FAILED' THEN 'Reproducibility Failed'
      WHEN rh.status = 'SUBMITTED'         THEN 'Pending Validation'
      WHEN rh.status = 'SUPERSEDED'        THEN 'Superseded by Resubmission'
      ELSE rh.status
    END AS validation_status,
    CASE
      WHEN rh.dq_validation_id IS NOT NULL THEN 'YES'
      ELSE 'NO'
    END AS has_dq_certificate
  FROM report_history rh
)

SELECT
  report_id,
  report_name,
  report_date,
  submission_timestamp,
  submitted_by,
  regulatory_framework,
  status,
  validation_status,
  has_dq_certificate,
  source_table_count,
  report_row_count,
  hours_to_submission,
  -- Rolling metrics
  COUNT(*) OVER (
    ORDER BY report_date
    ROWS BETWEEN 29 PRECEDING AND CURRENT ROW
  ) AS reports_last_30d,
  AVG(hours_to_submission) OVER (
    ORDER BY report_date
    ROWS BETWEEN 29 PRECEDING AND CURRENT ROW
  ) AS avg_hours_to_submission_30d
FROM report_validation
ORDER BY submission_timestamp DESC;


-- =============================================================================
-- 5. Control Total Reconciliation Trends (BCBS 239 Principle 6 -- Accuracy)
-- =============================================================================
-- Principle 6 requires that data accuracy is verified through reconciliation
-- with authoritative sources. This query tracks reconciliation pass/fail
-- rates over time and identifies persistent breaks.
--
-- Source: regulatory.audit.reconciliation_log
-- =============================================================================

WITH recon_results AS (
  SELECT
    rl.reconciliation_id,
    rl.reconciliation_date,
    rl.source_system,
    rl.target_system,
    rl.reconciliation_type,
    rl.risk_domain,
    rl.control_total_source,
    rl.control_total_target,
    rl.variance_amount,
    rl.variance_pct,
    rl.tolerance_pct,
    rl.status,
    CASE
      WHEN rl.status = 'PASS' THEN 1 ELSE 0
    END AS is_pass,
    CASE
      WHEN rl.status = 'BREAK' AND ABS(rl.variance_pct) > 1.0 THEN 'MATERIAL'
      WHEN rl.status = 'BREAK' THEN 'IMMATERIAL'
      ELSE 'N/A'
    END AS break_materiality
  FROM regulatory.audit.reconciliation_log rl
  WHERE rl.reconciliation_date >= DATEADD(DAY, -90, CURRENT_DATE())
),

daily_summary AS (
  SELECT
    reconciliation_date,
    risk_domain,
    COUNT(*)                                          AS total_recons,
    SUM(is_pass)                                      AS recons_passed,
    COUNT(*) - SUM(is_pass)                           AS recons_failed,
    ROUND(SUM(is_pass) * 100.0 / NULLIF(COUNT(*), 0), 2) AS pass_rate_pct,
    SUM(CASE WHEN break_materiality = 'MATERIAL' THEN 1 ELSE 0 END) AS material_breaks,
    MAX(ABS(variance_pct))                            AS max_variance_pct
  FROM recon_results
  GROUP BY reconciliation_date, risk_domain
),

trend AS (
  SELECT
    ds.*,
    AVG(pass_rate_pct) OVER (
      PARTITION BY risk_domain
      ORDER BY reconciliation_date
      ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
    ) AS pass_rate_7d_avg,
    -- Detect deteriorating trends (current rate below 7-day average)
    CASE
      WHEN pass_rate_pct < AVG(pass_rate_pct) OVER (
        PARTITION BY risk_domain
        ORDER BY reconciliation_date
        ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
      ) - 5.0 THEN 'DETERIORATING'
      WHEN pass_rate_pct >= 99.0 THEN 'EXCELLENT'
      WHEN pass_rate_pct >= 95.0 THEN 'ACCEPTABLE'
      ELSE 'AT_RISK'
    END AS trend_status
  FROM daily_summary ds
)

SELECT
  reconciliation_date,
  risk_domain,
  total_recons,
  recons_passed,
  recons_failed,
  pass_rate_pct,
  material_breaks,
  max_variance_pct,
  pass_rate_7d_avg,
  trend_status
FROM trend
ORDER BY reconciliation_date DESC, risk_domain;
