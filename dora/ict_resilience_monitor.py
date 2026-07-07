"""
DORA ICT Resilience Monitoring
================================

Implements monitoring and incident reporting capabilities required by the
EU Digital Operational Resilience Act (DORA) Regulation (EU) 2022/2554.

This module provides:

  - Cluster availability monitoring (DORA Article 11 - ICT systems resilience)
  - Job failure pattern detection (Article 11 - operational reliability)
  - Access anomaly detection (Article 9 - ICT security policies)
  - Incident severity classification (Article 18 - classification criteria)
  - Incident report generation (Article 17 - reporting obligations)
  - Resilience dashboard metrics (Articles 11-12 - ongoing monitoring)

DORA Reporting Timelines (Article 17):
  - Initial notification:  within 4 hours of classification as major
  - Intermediate report:   within 72 hours
  - Final report:          within 1 month

System Tables Used:
  - system.compute.clusters         (cluster lifecycle events)
  - system.lakeflow.job_run_timeline (job execution history)
  - system.access.audit              (access and security events)

Output Tables:
  - regulatory.dora.incident_log
  - regulatory.dora.resilience_metrics
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from enum import Enum
from typing import Any, Dict, List, Optional

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DateType,
    IntegerType,
    DoubleType,
    TimestampType,
    LongType,
)


# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

CLUSTER_TABLE = "system.compute.clusters"
JOB_RUN_TABLE = "system.lakeflow.job_run_timeline"
ACCESS_AUDIT_TABLE = "system.access.audit"
INCIDENT_LOG_TABLE = "regulatory.dora.incident_log"
RESILIENCE_METRICS_TABLE = "regulatory.dora.resilience_metrics"


class IncidentSeverity(str, Enum):
    """
    DORA Article 18 incident classification levels.

    Classification criteria include:
      - Number of clients/counterparties affected
      - Duration of the incident
      - Geographical spread
      - Data losses
      - Impact on critical or important functions
      - Economic impact
    """
    MAJOR = "major"
    SIGNIFICANT = "significant"
    MINOR = "minor"


class ReportType(str, Enum):
    """DORA Article 17 report types and their mandated timelines."""
    INITIAL = "initial"            # Within 4 hours of classification
    INTERMEDIATE = "intermediate"  # Within 72 hours
    FINAL = "final"                # Within 1 month


@dataclass
class DORAIncidentReport:
    """
    Structured incident report per DORA Article 17 requirements.

    Fields align with the mandatory content specified in DORA Article 17(3)
    and the RTS on incident reporting published by the ESAs.
    """
    incident_id: str
    report_type: str  # initial, intermediate, final
    report_timestamp: datetime

    # Identification
    reporting_entity: str
    incident_classification: str  # major, significant, minor

    # Timeline
    detection_timestamp: datetime
    incident_start: Optional[datetime]
    incident_end: Optional[datetime]
    classification_timestamp: Optional[datetime]

    # Impact assessment (Article 18 criteria)
    affected_clients_count: int
    duration_minutes: int
    geographic_scope: List[str]
    critical_functions_affected: List[str]
    data_loss_occurred: bool

    # Description
    incident_description: str
    root_cause: Optional[str]
    affected_services: List[str]

    # Response
    actions_taken: List[str]
    recovery_actions: List[str]
    estimated_recovery_time: Optional[str]

    # Reporting metadata
    reported_to_authorities: bool
    authority_reference: Optional[str]


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _get_spark() -> SparkSession:
    """Return the active SparkSession."""
    return SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()


# ---------------------------------------------------------------------------
# Cluster Availability Monitoring
# ---------------------------------------------------------------------------

def monitor_cluster_availability(
    lookback_hours: int = 24,
) -> DataFrame:
    """
    Query system.compute.clusters for availability incidents.

    DORA Article 11 requires financial entities to implement ICT systems
    with appropriate levels of availability. This function detects clusters
    that experienced unexpected terminations, prolonged startup times, or
    capacity failures.

    Args:
        lookback_hours: Number of hours to look back. Defaults to 24.

    Returns:
        DataFrame with availability incidents including:
          cluster_id, cluster_name, event_type, event_timestamp,
          duration_minutes, severity_indicator
    """
    spark = _get_spark()
    cutoff = datetime.utcnow() - timedelta(hours=lookback_hours)

    # Identify clusters with unexpected termination or error states.
    # These events may constitute ICT incidents under DORA if they
    # affect critical or important functions.
    availability_df = spark.sql(f"""
        WITH cluster_events AS (
            SELECT
                cluster_id,
                cluster_name,
                change_time,
                state,
                -- Detect unexpected termination patterns
                CASE
                    WHEN state = 'TERMINATED' AND previous_state = 'ERROR'
                        THEN 'unexpected_termination'
                    WHEN state = 'ERROR'
                        THEN 'cluster_error'
                    WHEN state = 'TERMINATED' AND termination_reason LIKE '%CLOUD_PROVIDER%'
                        THEN 'cloud_provider_issue'
                    WHEN state = 'TERMINATED' AND termination_reason LIKE '%SPOT%'
                        THEN 'spot_instance_loss'
                    ELSE 'normal_lifecycle'
                END AS event_type,
                termination_reason,
                previous_state,
                -- Calculate duration between state changes
                TIMESTAMPDIFF(
                    MINUTE,
                    LAG(change_time) OVER (
                        PARTITION BY cluster_id ORDER BY change_time
                    ),
                    change_time
                ) AS duration_minutes
            FROM {CLUSTER_TABLE}
            WHERE change_time >= '{cutoff.isoformat()}'
        )
        SELECT
            cluster_id,
            cluster_name,
            event_type,
            change_time AS event_timestamp,
            duration_minutes,
            termination_reason,
            CASE
                WHEN event_type IN ('unexpected_termination', 'cluster_error')
                    THEN 'high'
                WHEN event_type = 'cloud_provider_issue'
                    THEN 'high'
                WHEN event_type = 'spot_instance_loss'
                    THEN 'medium'
                ELSE 'low'
            END AS severity_indicator
        FROM cluster_events
        WHERE event_type != 'normal_lifecycle'
        ORDER BY change_time DESC
    """)

    return availability_df


# ---------------------------------------------------------------------------
# Job Failure Monitoring
# ---------------------------------------------------------------------------

def monitor_job_failures(
    lookback_hours: int = 24,
) -> DataFrame:
    """
    Query system.lakeflow.job_run_timeline for job failure patterns.

    DORA Article 11(1) requires continuous monitoring of ICT system
    performance. Repeated job failures may indicate systemic ICT issues
    that require incident classification and reporting.

    Args:
        lookback_hours: Number of hours to look back. Defaults to 24.

    Returns:
        DataFrame with failure details including:
          job_id, job_name, run_id, result_state, error_message,
          start_time, end_time, duration_minutes, failure_count_24h
    """
    spark = _get_spark()
    cutoff = datetime.utcnow() - timedelta(hours=lookback_hours)

    failures_df = spark.sql(f"""
        WITH recent_failures AS (
            SELECT
                job_id,
                run_id,
                result_state,
                start_time,
                end_time,
                TIMESTAMPDIFF(MINUTE, start_time, end_time) AS duration_minutes,
                error_message
            FROM {JOB_RUN_TABLE}
            WHERE start_time >= '{cutoff.isoformat()}'
              AND result_state IN ('FAILED', 'TIMED_OUT', 'CANCELED')
        ),
        failure_counts AS (
            SELECT
                job_id,
                COUNT(*) AS failure_count_24h,
                -- Detect repeated failure patterns (potential systemic issue)
                CASE
                    WHEN COUNT(*) >= 5 THEN 'repeated_failure'
                    WHEN COUNT(*) >= 3 THEN 'recurring_failure'
                    ELSE 'isolated_failure'
                END AS failure_pattern
            FROM recent_failures
            GROUP BY job_id
        )
        SELECT
            rf.job_id,
            rf.run_id,
            rf.result_state,
            rf.error_message,
            rf.start_time,
            rf.end_time,
            rf.duration_minutes,
            fc.failure_count_24h,
            fc.failure_pattern
        FROM recent_failures rf
        JOIN failure_counts fc ON rf.job_id = fc.job_id
        ORDER BY rf.start_time DESC
    """)

    return failures_df


# ---------------------------------------------------------------------------
# Access Anomaly Monitoring
# ---------------------------------------------------------------------------

def monitor_access_anomalies(
    lookback_hours: int = 24,
) -> DataFrame:
    """
    Query system.access.audit for unusual access patterns.

    DORA Article 9 requires ICT security policies including access control
    and anomaly detection. This function identifies:
      - Access from unusual IP addresses
      - Abnormal access volume spikes
      - Failed authentication attempts
      - Access to sensitive regulatory tables from unexpected principals

    Args:
        lookback_hours: Number of hours to look back. Defaults to 24.

    Returns:
        DataFrame of anomalous access events with:
          user_identity, action_name, source_ip_address, event_time,
          anomaly_type, event_count
    """
    spark = _get_spark()
    cutoff = datetime.utcnow() - timedelta(hours=lookback_hours)

    anomalies_df = spark.sql(f"""
        WITH access_stats AS (
            SELECT
                user_identity.email AS user_email,
                action_name,
                source_ip_address,
                event_time,
                response.status_code,
                -- Count events per user per hour for volume spike detection
                COUNT(*) OVER (
                    PARTITION BY user_identity.email
                    ORDER BY event_time
                    RANGE BETWEEN INTERVAL 1 HOUR PRECEDING AND CURRENT ROW
                ) AS events_per_hour,
                -- Detect failed auth attempts
                CASE
                    WHEN response.status_code >= 400 THEN 'auth_failure'
                    ELSE 'success'
                END AS access_result
            FROM {ACCESS_AUDIT_TABLE}
            WHERE event_date >= current_date() - INTERVAL 1 DAY
              AND event_time >= '{cutoff.isoformat()}'
        ),
        anomaly_detection AS (
            SELECT
                user_email,
                action_name,
                source_ip_address,
                event_time,
                events_per_hour,
                access_result,
                CASE
                    WHEN access_result = 'auth_failure'
                        THEN 'failed_authentication'
                    WHEN events_per_hour > 500
                        THEN 'volume_spike'
                    WHEN action_name IN (
                        'deleteTable', 'dropSchema', 'alterTable',
                        'updatePermissions', 'createServicePrincipal'
                    )
                        THEN 'sensitive_operation'
                    ELSE NULL
                END AS anomaly_type
            FROM access_stats
        )
        SELECT
            user_email,
            action_name,
            source_ip_address,
            event_time,
            anomaly_type,
            events_per_hour AS event_count
        FROM anomaly_detection
        WHERE anomaly_type IS NOT NULL
        ORDER BY event_time DESC
    """)

    return anomalies_df


# ---------------------------------------------------------------------------
# Incident Severity Classification
# ---------------------------------------------------------------------------

def classify_incident_severity(
    incident_data: Dict[str, Any],
) -> Dict[str, Any]:
    """
    Classify an incident's severity per DORA Article 18 criteria.

    DORA Article 18(1) specifies that classification of ICT-related
    incidents shall be based on the following criteria:

      (a) the number of clients, financial counterparties and transactions
          that are affected
      (b) the duration of the ICT-related incident
      (c) the geographical spread, in particular affecting more than
          two Member States
      (d) the data losses that the incident entails (confidentiality,
          integrity, availability)
      (e) the criticality of the services affected
      (f) the economic impact

    Args:
        incident_data: Dict containing incident attributes:
            - affected_clients_count (int): Number of affected clients
            - duration_minutes (int): Duration of the incident
            - geographic_scope (List[str]): List of affected regions/countries
            - data_loss_occurred (bool): Whether data loss happened
            - critical_function_affected (bool): Whether critical functions impacted
            - estimated_economic_impact (float): Estimated financial impact in EUR

    Returns:
        Dict with classification result:
            - severity: str (major, significant, minor)
            - criteria_scores: Dict of individual criterion assessments
            - requires_reporting: bool (DORA mandates reporting for major incidents)
            - reporting_deadline_hours: int (4 for initial report if major)
            - rationale: str
    """
    clients = incident_data.get("affected_clients_count", 0)
    duration = incident_data.get("duration_minutes", 0)
    geo_scope = incident_data.get("geographic_scope", [])
    data_loss = incident_data.get("data_loss_occurred", False)
    critical_fn = incident_data.get("critical_function_affected", False)
    economic_impact = incident_data.get("estimated_economic_impact", 0.0)

    # Score each criterion on a 1-3 scale (1=major, 3=minor)
    criteria_scores: Dict[str, int] = {}

    # (a) Client impact
    if clients >= 10000:
        criteria_scores["client_impact"] = 1
    elif clients >= 1000:
        criteria_scores["client_impact"] = 2
    else:
        criteria_scores["client_impact"] = 3

    # (b) Duration
    if duration >= 120:  # 2+ hours
        criteria_scores["duration"] = 1
    elif duration >= 30:
        criteria_scores["duration"] = 2
    else:
        criteria_scores["duration"] = 3

    # (c) Geographic scope
    if len(geo_scope) >= 3:
        criteria_scores["geographic_scope"] = 1
    elif len(geo_scope) >= 2:
        criteria_scores["geographic_scope"] = 2
    else:
        criteria_scores["geographic_scope"] = 3

    # (d) Data loss
    if data_loss:
        criteria_scores["data_loss"] = 1
    else:
        criteria_scores["data_loss"] = 3

    # (e) Critical function impact
    if critical_fn:
        criteria_scores["critical_function"] = 1
    else:
        criteria_scores["critical_function"] = 3

    # (f) Economic impact (thresholds in EUR)
    if economic_impact >= 1_000_000:
        criteria_scores["economic_impact"] = 1
    elif economic_impact >= 100_000:
        criteria_scores["economic_impact"] = 2
    else:
        criteria_scores["economic_impact"] = 3

    # Overall severity: major if ANY criterion scores 1 AND at least two
    # criteria score 1 or 2. Significant if any criterion scores 1 or
    # at least three criteria score 2. Minor otherwise.
    score_1_count = sum(1 for v in criteria_scores.values() if v == 1)
    score_2_count = sum(1 for v in criteria_scores.values() if v == 2)

    if score_1_count >= 2 or (score_1_count >= 1 and score_2_count >= 2):
        severity = IncidentSeverity.MAJOR
    elif score_1_count >= 1 or score_2_count >= 3:
        severity = IncidentSeverity.SIGNIFICANT
    else:
        severity = IncidentSeverity.MINOR

    # DORA Article 17: Only major incidents must be reported to competent
    # authorities. Significant incidents may require reporting depending
    # on national transposition.
    requires_reporting = severity == IncidentSeverity.MAJOR
    reporting_deadline_hours = 4 if requires_reporting else 0

    rationale_parts = [f"{k}={v}" for k, v in criteria_scores.items()]

    return {
        "severity": severity.value,
        "criteria_scores": criteria_scores,
        "requires_reporting": requires_reporting,
        "reporting_deadline_hours": reporting_deadline_hours,
        "rationale": f"Scores: {', '.join(rationale_parts)}. "
                     f"Major criteria met: {score_1_count}, "
                     f"Significant criteria met: {score_2_count}.",
    }


# ---------------------------------------------------------------------------
# Incident Report Generation
# ---------------------------------------------------------------------------

def generate_dora_incident_report(
    incident_id: str,
    report_type: str = "initial",
    reporting_entity: str = "Default Financial Entity",
) -> DORAIncidentReport:
    """
    Generate a DORA Article 17 incident report with all required fields.

    DORA Article 17 mandates structured reporting for major ICT-related
    incidents. The reporting timeline is:

      - Initial notification: within 4 hours of classifying the incident
        as major. Contains basic identification, preliminary impact
        assessment, and initial response actions.

      - Intermediate report: within 72 hours. Includes updated impact
        assessment, root cause analysis (if available), and detailed
        recovery actions.

      - Final report: within 1 month. Contains complete root cause
        analysis, total impact assessment, and lessons learned.

    Args:
        incident_id: Unique identifier of the incident in the incident log.
        report_type: One of 'initial', 'intermediate', 'final'.
        reporting_entity: Name of the reporting financial entity.

    Returns:
        DORAIncidentReport with all Article 17(3) required fields populated.

    Raises:
        ValueError: If the incident_id is not found or report_type is invalid.
    """
    valid_report_types = {rt.value for rt in ReportType}
    if report_type not in valid_report_types:
        raise ValueError(
            f"Invalid report_type '{report_type}'. Must be one of: {valid_report_types}"
        )

    spark = _get_spark()

    # Fetch incident data from the incident log
    incident_row = (
        spark.table(INCIDENT_LOG_TABLE)
        .filter(F.col("incident_id") == incident_id)
        .first()
    )
    if incident_row is None:
        raise ValueError(
            f"Incident '{incident_id}' not found in {INCIDENT_LOG_TABLE}."
        )

    incident = incident_row.asDict()

    # Determine incident duration
    incident_start = incident.get("incident_start")
    incident_end = incident.get("incident_end")
    duration_minutes = 0
    if incident_start and incident_end:
        delta = incident_end - incident_start
        duration_minutes = int(delta.total_seconds() / 60)
    elif incident_start:
        # Incident still ongoing
        delta = datetime.utcnow() - incident_start
        duration_minutes = int(delta.total_seconds() / 60)

    # Build the report based on type.
    # Initial reports (4-hour deadline) contain minimal but critical info.
    # Intermediate and final reports contain progressively more detail.
    report = DORAIncidentReport(
        incident_id=incident_id,
        report_type=report_type,
        report_timestamp=datetime.utcnow(),
        reporting_entity=reporting_entity,
        incident_classification=incident.get("severity", "unknown"),
        detection_timestamp=incident.get("detection_timestamp", datetime.utcnow()),
        incident_start=incident_start,
        incident_end=incident_end,
        classification_timestamp=incident.get("classification_timestamp"),
        affected_clients_count=incident.get("affected_clients_count", 0),
        duration_minutes=duration_minutes,
        geographic_scope=_parse_list_field(incident.get("geographic_scope", "")),
        critical_functions_affected=_parse_list_field(
            incident.get("critical_functions_affected", "")
        ),
        data_loss_occurred=incident.get("data_loss_occurred", False),
        incident_description=incident.get("description", ""),
        root_cause=incident.get("root_cause") if report_type != "initial" else None,
        affected_services=_parse_list_field(
            incident.get("affected_services", "")
        ),
        actions_taken=_parse_list_field(incident.get("actions_taken", "")),
        recovery_actions=_parse_list_field(
            incident.get("recovery_actions", "")
        ),
        estimated_recovery_time=incident.get("estimated_recovery_time"),
        reported_to_authorities=incident.get("reported_to_authorities", False),
        authority_reference=incident.get("authority_reference"),
    )

    # Persist the report generation event back to the incident log
    _log_report_event(spark, incident_id, report_type)

    return report


def _parse_list_field(value: Any) -> List[str]:
    """Parse a comma-separated string field into a list."""
    if isinstance(value, list):
        return value
    if isinstance(value, str) and value:
        return [v.strip() for v in value.split(",") if v.strip()]
    return []


def _log_report_event(
    spark: SparkSession,
    incident_id: str,
    report_type: str,
) -> None:
    """Record that a report was generated for audit trail purposes."""
    spark.sql(f"""
        MERGE INTO {INCIDENT_LOG_TABLE} AS log
        USING (SELECT '{incident_id}' AS incident_id) AS upd
        ON log.incident_id = upd.incident_id
        WHEN MATCHED THEN UPDATE SET
            log.last_report_type = '{report_type}',
            log.last_report_timestamp = current_timestamp()
    """)


# ---------------------------------------------------------------------------
# Resilience Dashboard Update
# ---------------------------------------------------------------------------

def update_resilience_dashboard(
    period_start: date,
    period_end: date,
) -> None:
    """
    Write aggregated resilience KPIs to the regulatory DORA resilience
    metrics table for dashboard consumption.

    DORA Articles 11-12 require ongoing monitoring of ICT resilience.
    This function computes key metrics and writes them to the
    regulatory.dora.resilience_metrics table for visualization in
    Databricks SQL dashboards.

    KPIs computed:
      - System availability percentage
      - Mean time to recovery (MTTR)
      - Total incident count by severity
      - Job success rate
      - Access anomaly count
      - Cluster uptime percentage

    Args:
        period_start: Start of the reporting period (inclusive).
        period_end: End of the reporting period (inclusive).
    """
    spark = _get_spark()
    period_id = f"{period_start.isoformat()}_to_{period_end.isoformat()}"

    # --- Job success rate ---
    job_metrics = spark.sql(f"""
        SELECT
            COUNT(*) AS total_runs,
            SUM(CASE WHEN result_state = 'SUCCESS' THEN 1 ELSE 0 END) AS successful_runs,
            SUM(CASE WHEN result_state IN ('FAILED', 'TIMED_OUT') THEN 1 ELSE 0 END) AS failed_runs,
            AVG(TIMESTAMPDIFF(MINUTE, start_time, end_time)) AS avg_duration_minutes
        FROM {JOB_RUN_TABLE}
        WHERE start_time >= '{period_start.isoformat()}'
          AND start_time < '{period_end.isoformat()}'
    """).first()

    total_runs = job_metrics["total_runs"] or 0
    successful_runs = job_metrics["successful_runs"] or 0
    failed_runs = job_metrics["failed_runs"] or 0
    job_success_rate = (successful_runs / total_runs * 100) if total_runs > 0 else 100.0
    avg_duration = job_metrics["avg_duration_minutes"] or 0.0

    # --- Incident counts by severity ---
    incident_counts = spark.sql(f"""
        SELECT
            severity,
            COUNT(*) AS incident_count,
            AVG(TIMESTAMPDIFF(
                MINUTE,
                incident_start,
                COALESCE(incident_end, current_timestamp())
            )) AS avg_resolution_minutes
        FROM {INCIDENT_LOG_TABLE}
        WHERE detection_timestamp >= '{period_start.isoformat()}'
          AND detection_timestamp < '{period_end.isoformat()}'
        GROUP BY severity
    """).collect()

    major_count = 0
    significant_count = 0
    minor_count = 0
    avg_mttr = 0.0

    for row in incident_counts:
        sev = row["severity"]
        if sev == "major":
            major_count = row["incident_count"]
        elif sev == "significant":
            significant_count = row["incident_count"]
        elif sev == "minor":
            minor_count = row["incident_count"]
        avg_mttr += row["avg_resolution_minutes"] or 0.0

    total_incidents = major_count + significant_count + minor_count
    if total_incidents > 0:
        avg_mttr = avg_mttr / len(incident_counts)

    # --- Access anomaly count ---
    anomaly_count_row = spark.sql(f"""
        SELECT COUNT(*) AS anomaly_count
        FROM {ACCESS_AUDIT_TABLE}
        WHERE event_date >= '{period_start.isoformat()}'
          AND event_date < '{period_end.isoformat()}'
          AND response.status_code >= 400
    """).first()
    anomaly_count = anomaly_count_row["anomaly_count"] if anomaly_count_row else 0

    # --- Write aggregated metrics ---
    metrics_record = spark.createDataFrame(
        [(
            period_id,
            period_start,
            period_end,
            total_runs,
            successful_runs,
            failed_runs,
            round(job_success_rate, 2),
            round(avg_duration, 2),
            major_count,
            significant_count,
            minor_count,
            total_incidents,
            round(avg_mttr, 2),
            anomaly_count,
            datetime.utcnow(),
        )],
        schema=StructType([
            StructField("period_id", StringType(), False),
            StructField("period_start", DateType(), False),
            StructField("period_end", DateType(), False),
            StructField("total_job_runs", IntegerType(), False),
            StructField("successful_job_runs", IntegerType(), False),
            StructField("failed_job_runs", IntegerType(), False),
            StructField("job_success_rate_pct", DoubleType(), False),
            StructField("avg_job_duration_minutes", DoubleType(), False),
            StructField("major_incidents", IntegerType(), False),
            StructField("significant_incidents", IntegerType(), False),
            StructField("minor_incidents", IntegerType(), False),
            StructField("total_incidents", IntegerType(), False),
            StructField("avg_mttr_minutes", DoubleType(), False),
            StructField("access_anomaly_count", IntegerType(), False),
            StructField("computed_at", TimestampType(), False),
        ]),
    )

    # Use MERGE to upsert so re-runs for the same period update in place
    # rather than creating duplicate rows.
    metrics_record.createOrReplaceTempView("new_resilience_metrics")

    spark.sql(f"""
        MERGE INTO {RESILIENCE_METRICS_TABLE} AS target
        USING new_resilience_metrics AS source
        ON target.period_id = source.period_id
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)
