-- =============================================================================
-- Regulatory Compliance Alert Queries
-- Framework: BCBS 239 / DORA / SR 11-7
-- Target: Databricks SQL Alerts (pre-configured, schedule every 15 min)
--
-- Each query returns rows ONLY when an alert condition is triggered.
-- Configure each as a Databricks SQL Alert with notification to the
-- regulatory operations team channel.
-- =============================================================================


-- =============================================================================
-- Alert 1: SLA Breach Alert
-- BCBS 239 Principle 11 (Reporting) / Principle 13 (Timeliness)
-- Triggers when: a regulatory pipeline has not completed by the SLA deadline
--   (19:00 UTC = 17:00 market close + 2hr buffer) on the current business day.
-- =============================================================================

WITH todays_sla AS (
  SELECT
    CAST(CONCAT(CURRENT_DATE(), ' 19:00:00') AS TIMESTAMP) AS sla_deadline,
    CURRENT_TIMESTAMP()                                     AS check_time
),

regulatory_runs_today AS (
  SELECT
    jrt.job_id,
    jrt.job_name,
    jrt.run_id,
    jrt.period_start_time   AS run_start,
    jrt.period_end_time     AS run_end,
    jrt.result_state
  FROM system.lakeflow.job_run_timeline jrt
  WHERE DATE(jrt.period_start_time) = CURRENT_DATE()
    AND (LOWER(jrt.job_name) LIKE '%regulatory%' OR LOWER(jrt.job_name) LIKE '%reg_%')
)

SELECT
  'SLA_BREACH' AS alert_type,
  'CRITICAL'   AS severity,
  rr.job_name,
  rr.job_id,
  rr.run_id,
  rr.run_start,
  rr.run_end,
  rr.result_state,
  s.sla_deadline,
  TIMESTAMPDIFF(MINUTE, s.sla_deadline, COALESCE(rr.run_end, s.check_time)) AS minutes_past_sla,
  CONCAT(
    'Pipeline "', rr.job_name, '" ',
    CASE
      WHEN rr.result_state = 'FAILED' THEN 'FAILED'
      WHEN rr.run_end IS NULL          THEN 'is still running'
      ELSE CONCAT('completed at ', rr.run_end)
    END,
    ' -- SLA deadline was ', s.sla_deadline
  ) AS alert_message
FROM regulatory_runs_today rr
CROSS JOIN todays_sla s
WHERE
  -- Alert if: pipeline failed, or completed after SLA, or still running past SLA
  rr.result_state = 'FAILED'
  OR (rr.run_end IS NOT NULL AND rr.run_end > s.sla_deadline)
  OR (rr.run_end IS NULL AND s.check_time > s.sla_deadline);


-- =============================================================================
-- Alert 2: DQ Violation Spike Alert
-- BCBS 239 Principle 6 (Accuracy) / Principle 7 (Timeliness)
-- Triggers when: any regulatory table has a DQ violation rate exceeding 5%
--   in the most recent monitoring window.
-- =============================================================================

WITH latest_dq AS (
  SELECT
    tqm.catalog_name,
    tqm.schema_name,
    tqm.table_name,
    tqm.column_name,
    tqm.metric_name,
    tqm.metric_value,
    tqm.window_start,
    tqm.window_end,
    ROW_NUMBER() OVER (
      PARTITION BY tqm.catalog_name, tqm.schema_name, tqm.table_name,
                   tqm.column_name, tqm.metric_name
      ORDER BY tqm.window_end DESC
    ) AS rn
  FROM system.quality.table_quality_metrics tqm
  WHERE tqm.catalog_name = 'regulatory'
),

current_violations AS (
  SELECT
    CONCAT(catalog_name, '.', schema_name, '.', table_name) AS full_table_name,
    metric_name,
    COUNT(*)                                                             AS checks_run,
    SUM(CASE WHEN metric_value = 0 THEN 1 ELSE 0 END)                   AS violations,
    ROUND(
      SUM(CASE WHEN metric_value = 0 THEN 1.0 ELSE 0.0 END)
      / NULLIF(COUNT(*), 0) * 100, 2
    ) AS violation_rate_pct
  FROM latest_dq
  WHERE rn = 1
  GROUP BY catalog_name, schema_name, table_name, metric_name
)

SELECT
  'DQ_VIOLATION_SPIKE' AS alert_type,
  CASE
    WHEN violation_rate_pct > 10.0 THEN 'CRITICAL'
    ELSE 'WARNING'
  END AS severity,
  full_table_name,
  metric_name,
  checks_run,
  violations,
  violation_rate_pct,
  CONCAT(
    'Table "', full_table_name, '" has a ', violation_rate_pct,
    '% violation rate for metric "', metric_name,
    '" (', violations, ' of ', checks_run, ' checks failed). Threshold: 5%.'
  ) AS alert_message
FROM current_violations
WHERE violation_rate_pct > 5.0;


-- =============================================================================
-- Alert 3: Lineage Gap Alert
-- BCBS 239 Principle 2 (Data Architecture) / Principle 3 (Accuracy & Integrity)
-- Triggers when: a regulatory table exists without any Unity Catalog column
--   lineage, indicating a gap in the data provenance chain.
-- =============================================================================

WITH regulatory_tables AS (
  SELECT
    CONCAT(t.table_catalog, '.', t.table_schema, '.', t.table_name) AS full_table_name,
    t.table_schema,
    t.created AS table_created
  FROM system.information_schema.tables t
  WHERE t.table_catalog = 'regulatory'
    AND t.table_type = 'MANAGED'
),

tables_with_lineage AS (
  SELECT DISTINCT
    target_table_full_name AS full_table_name
  FROM system.lineage.table_column_lineage
  WHERE target_table_catalog = 'regulatory'
)

SELECT
  'LINEAGE_GAP'  AS alert_type,
  'WARNING'      AS severity,
  rt.full_table_name,
  rt.table_schema AS risk_domain,
  rt.table_created,
  DATEDIFF(CURRENT_DATE(), rt.table_created) AS days_without_lineage,
  CONCAT(
    'Table "', rt.full_table_name,
    '" (created ', rt.table_created,
    ') has no Unity Catalog column-level lineage. ',
    'All regulatory tables require full lineage per BCBS 239 Principle 2.'
  ) AS alert_message
FROM regulatory_tables rt
LEFT JOIN tables_with_lineage twl ON rt.full_table_name = twl.full_table_name
WHERE twl.full_table_name IS NULL;


-- =============================================================================
-- Alert 4: Reconciliation Failure Alert
-- BCBS 239 Principle 6 (Accuracy)
-- Triggers when: any control-total reconciliation has status = 'BREAK' in
--   the last 24 hours, indicating a mismatch between source and target systems.
-- =============================================================================

SELECT
  'RECONCILIATION_FAILURE' AS alert_type,
  CASE
    WHEN ABS(rl.variance_pct) > 1.0 THEN 'CRITICAL'
    ELSE 'WARNING'
  END AS severity,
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
  CONCAT(
    'Reconciliation BREAK between "', rl.source_system, '" and "', rl.target_system,
    '" for ', rl.risk_domain, ' (', rl.reconciliation_type, '). ',
    'Variance: ', rl.variance_pct, '% (tolerance: ', rl.tolerance_pct, '%). ',
    'Amount difference: ', rl.variance_amount
  ) AS alert_message
FROM regulatory.audit.reconciliation_log rl
WHERE rl.status = 'BREAK'
  AND rl.reconciliation_date >= DATEADD(HOUR, -24, CURRENT_TIMESTAMP());


-- =============================================================================
-- Alert 5: Agent Escalation Alert
-- DORA Art. 12 / SR 11-7
-- Triggers when: an AI agent has escalated an action due to a novel failure
--   mode, low confidence, or policy override requirement.
-- =============================================================================

SELECT
  'AGENT_ESCALATION' AS alert_type,
  CASE
    WHEN aca.escalation_reason LIKE '%novel%'  THEN 'CRITICAL'
    WHEN aca.confidence_score < 0.5            THEN 'CRITICAL'
    ELSE 'WARNING'
  END AS severity,
  aca.action_id,
  aca.action_timestamp,
  aca.agent_name,
  aca.agent_version,
  aca.action,
  aca.action_status,
  aca.confidence_score,
  aca.escalated_to,
  aca.escalation_reason,
  aca.affected_tables,
  aca.regulatory_framework,
  CONCAT(
    'Agent "', aca.agent_name, '" (v', COALESCE(aca.agent_version, '?'), ') ',
    'escalated action "', aca.action, '" to ', COALESCE(aca.escalated_to, 'unassigned'), '. ',
    'Reason: ', COALESCE(aca.escalation_reason, 'not specified'), '. ',
    'Confidence: ', COALESCE(CAST(aca.confidence_score AS STRING), 'N/A'), '.'
  ) AS alert_message
FROM regulatory.audit.agent_compliance_actions aca
WHERE aca.action_status = 'ESCALATED'
  AND aca.action_timestamp >= DATEADD(HOUR, -24, CURRENT_TIMESTAMP());


-- =============================================================================
-- Alert 6: DORA ICT Incident Alert
-- DORA Art. 17-19 (ICT-related Incident Management)
-- Triggers when: a critical ICT incident has been logged in the pipeline
--   events audit table, requiring immediate escalation per DORA Art. 19.
-- =============================================================================

SELECT
  'DORA_ICT_INCIDENT' AS alert_type,
  'CRITICAL'          AS severity,
  pe.event_id,
  pe.event_timestamp,
  pe.event_type,
  pe.pipeline_name,
  pe.pipeline_run_id,
  pe.job_id,
  pe.details,
  pe.source_system,
  pe.user_identity,
  pe.correlation_id,
  CONCAT(
    'CRITICAL ICT incident detected in pipeline "',
    COALESCE(pe.pipeline_name, 'unknown'), '". ',
    'Event type: ', pe.event_type, '. ',
    'Source system: ', COALESCE(pe.source_system, 'unknown'), '. ',
    'DORA Art. 19 requires notification to competent authority within 4 hours. ',
    'Correlation ID: ', COALESCE(pe.correlation_id, 'none'), '.'
  ) AS alert_message
FROM regulatory.audit.pipeline_events pe
WHERE pe.severity = 'CRITICAL'
  AND pe.regulatory_framework = 'DORA'
  AND pe.event_timestamp >= DATEADD(HOUR, -4, CURRENT_TIMESTAMP());
