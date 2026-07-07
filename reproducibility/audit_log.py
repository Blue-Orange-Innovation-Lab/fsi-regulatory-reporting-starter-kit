"""
Immutable Audit Log Framework
==============================
BCBS 239 Principles 6, 7, 11 / DORA Art. 11, 12 / SR 11-7

Provides append-only, tamper-evident audit logging for all regulatory pipeline
events, agent compliance actions, and data access operations. All log tables
use Delta Lake with Change Data Feed enabled and 7-year retention to satisfy
supervisory record-keeping requirements.

Tables managed:
  - regulatory.audit.pipeline_events          -- pipeline lifecycle events
  - regulatory.audit.agent_compliance_actions -- AI agent compliance actions
  - regulatory.audit.data_access_log          -- regulatory-context access log
"""

from datetime import datetime, timezone
from typing import Any

from pyspark.sql import SparkSession


# ---------------------------------------------------------------------------
# Table names
# ---------------------------------------------------------------------------
PIPELINE_EVENTS_TABLE = "regulatory.audit.pipeline_events"
AGENT_ACTIONS_TABLE = "regulatory.audit.agent_compliance_actions"
DATA_ACCESS_TABLE = "regulatory.audit.data_access_log"


# ---------------------------------------------------------------------------
# DDL: Pipeline Events
# ---------------------------------------------------------------------------
PIPELINE_EVENTS_DDL = """
CREATE TABLE IF NOT EXISTS regulatory.audit.pipeline_events (
  event_id              STRING        NOT NULL
    COMMENT 'Unique identifier for this audit event (UUID).',
  event_timestamp       TIMESTAMP     NOT NULL
    COMMENT 'UTC timestamp when the event occurred.',
  event_type            STRING        NOT NULL
    COMMENT 'Event category: PIPELINE_START, PIPELINE_COMPLETE, PIPELINE_FAIL, DQ_CHECK, RECONCILIATION, SUBMISSION, RESTATEMENT.',
  pipeline_name         STRING
    COMMENT 'Name of the DLT or Workflows pipeline that generated this event.',
  pipeline_run_id       STRING
    COMMENT 'Unique run identifier from Databricks Workflows / DLT.',
  job_id                STRING
    COMMENT 'Databricks Job ID.',
  severity              STRING        NOT NULL  DEFAULT 'INFO'
    COMMENT 'Event severity: DEBUG, INFO, WARN, ERROR, CRITICAL.',
  details               STRING        NOT NULL
    COMMENT 'JSON-encoded event payload with context-specific fields.',
  source_system         STRING
    COMMENT 'System of record that originated the event.',
  user_identity         STRING        NOT NULL
    COMMENT 'Identity of the user or service principal that triggered the event.',
  regulatory_framework  STRING
    COMMENT 'Applicable framework: BCBS_239, DORA, SR_11_7.',
  bcbs239_principle     STRING
    COMMENT 'BCBS 239 principle reference (e.g., Principle_6_Accuracy).',
  correlation_id        STRING
    COMMENT 'Correlation ID for tracing related events across pipelines.'
)
USING DELTA
COMMENT 'Append-only audit log for regulatory pipeline lifecycle events. BCBS 239 / DORA Art. 11.'
TBLPROPERTIES (
  'delta.enableChangeDataFeed'        = 'true',
  'delta.logRetentionDuration'        = 'interval 2555 days',
  'delta.deletedFileRetentionDuration'= 'interval 2555 days',
  'delta.appendOnly'                  = 'true',
  'regulatory.classification'         = 'AUDIT',
  'regulatory.retention_years'        = '7',
  'regulatory.framework'              = 'BCBS_239,DORA',
  'regulatory.immutable'              = 'true'
)
PARTITIONED BY (event_type)
"""


# ---------------------------------------------------------------------------
# DDL: Agent Compliance Actions
# ---------------------------------------------------------------------------
AGENT_ACTIONS_DDL = """
CREATE TABLE IF NOT EXISTS regulatory.audit.agent_compliance_actions (
  action_id             STRING        NOT NULL
    COMMENT 'Unique identifier for this agent action (UUID).',
  action_timestamp      TIMESTAMP     NOT NULL
    COMMENT 'UTC timestamp when the agent action occurred.',
  agent_name            STRING        NOT NULL
    COMMENT 'Name of the Agent Bricks agent (e.g., dq_remediation_agent, lineage_validator).',
  agent_version         STRING
    COMMENT 'Semantic version of the agent deployment.',
  action                STRING        NOT NULL
    COMMENT 'Action performed: DQ_REMEDIATION, LINEAGE_VALIDATION, ANOMALY_DETECTION, ESCALATION, REPORT_GENERATION, ICT_INCIDENT_TRIAGE.',
  action_status         STRING        NOT NULL  DEFAULT 'COMPLETED'
    COMMENT 'Outcome: COMPLETED, FAILED, ESCALATED, TIMEOUT.',
  details               STRING        NOT NULL
    COMMENT 'JSON-encoded action details including inputs, outputs, and reasoning.',
  affected_tables       ARRAY<STRING>
    COMMENT 'List of Unity Catalog tables affected by this action.',
  confidence_score      DECIMAL(5,4)
    COMMENT 'Agent confidence score for the action (0.0000 to 1.0000).',
  escalated_to          STRING
    COMMENT 'Identity of the human reviewer if the action was escalated.',
  escalation_reason     STRING
    COMMENT 'Reason for escalation (novel failure mode, low confidence, policy override).',
  regulatory_framework  STRING
    COMMENT 'Applicable framework: BCBS_239, DORA, SR_11_7.',
  correlation_id        STRING
    COMMENT 'Correlation ID linking this action to pipeline events.'
)
USING DELTA
COMMENT 'Append-only audit log for AI agent compliance actions. Satisfies DORA Art. 12 ICT risk management and SR 11-7 model governance.'
TBLPROPERTIES (
  'delta.enableChangeDataFeed'        = 'true',
  'delta.logRetentionDuration'        = 'interval 2555 days',
  'delta.deletedFileRetentionDuration'= 'interval 2555 days',
  'delta.appendOnly'                  = 'true',
  'regulatory.classification'         = 'AUDIT',
  'regulatory.retention_years'        = '7',
  'regulatory.framework'              = 'DORA,SR_11_7',
  'regulatory.immutable'              = 'true'
)
PARTITIONED BY (action)
"""


# ---------------------------------------------------------------------------
# DDL: Data Access Log
# ---------------------------------------------------------------------------
DATA_ACCESS_DDL = """
CREATE TABLE IF NOT EXISTS regulatory.audit.data_access_log (
  access_id             STRING        NOT NULL
    COMMENT 'Unique identifier for this access event (UUID).',
  access_timestamp      TIMESTAMP     NOT NULL
    COMMENT 'UTC timestamp of the data access.',
  user_identity         STRING        NOT NULL
    COMMENT 'Identity of the user or service principal accessing the data.',
  user_ip               STRING
    COMMENT 'Source IP address of the accessor.',
  catalog_name          STRING        NOT NULL
    COMMENT 'Unity Catalog catalog name.',
  schema_name           STRING        NOT NULL
    COMMENT 'Unity Catalog schema name.',
  table_name            STRING        NOT NULL
    COMMENT 'Unity Catalog table name.',
  operation             STRING        NOT NULL
    COMMENT 'Operation type: SELECT, INSERT, UPDATE, DELETE, MERGE, DESCRIBE, ALTER.',
  operation_context     STRING
    COMMENT 'Context of the access: PIPELINE, INTERACTIVE_QUERY, REPORT_GENERATION, AUDIT, EXPORT.',
  regulatory_context    STRING
    COMMENT 'Regulatory purpose: BCBS239_REPORTING, DORA_ICT_AUDIT, SR117_MODEL_VALIDATION, SUPERVISORY_REQUEST.',
  query_hash            STRING
    COMMENT 'SHA-256 hash of the SQL query executed.',
  rows_affected         BIGINT
    COMMENT 'Number of rows read or modified.',
  data_classification   STRING
    COMMENT 'Data classification level: PUBLIC, INTERNAL, CONFIDENTIAL, RESTRICTED.',
  source_audit_id       STRING
    COMMENT 'Reference to system.access.audit event ID for cross-reference.'
)
USING DELTA
COMMENT 'Regulatory-context supplement to system.access.audit. Adds business context to platform access events. BCBS 239 Principle 7.'
TBLPROPERTIES (
  'delta.enableChangeDataFeed'        = 'true',
  'delta.logRetentionDuration'        = 'interval 2555 days',
  'delta.deletedFileRetentionDuration'= 'interval 2555 days',
  'delta.appendOnly'                  = 'true',
  'regulatory.classification'         = 'AUDIT',
  'regulatory.retention_years'        = '7',
  'regulatory.framework'              = 'BCBS_239,DORA',
  'regulatory.immutable'              = 'true'
)
PARTITIONED BY (operation)
"""


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _get_spark() -> SparkSession:
    """Return the active SparkSession."""
    return SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()


def _generate_uuid() -> str:
    """Generate a UUID v4 string."""
    import uuid
    return str(uuid.uuid4())


def _now_utc() -> datetime:
    """Return the current UTC timestamp."""
    return datetime.now(timezone.utc)


# ---------------------------------------------------------------------------
# Pipeline Events
# ---------------------------------------------------------------------------

def log_pipeline_event(
    event_type: str,
    details: dict[str, Any],
    pipeline_name: str | None = None,
    pipeline_run_id: str | None = None,
    job_id: str | None = None,
    severity: str = "INFO",
    source_system: str | None = None,
    regulatory_framework: str | None = None,
    bcbs239_principle: str | None = None,
    correlation_id: str | None = None,
) -> str:
    """
    Write an immutable audit entry for a pipeline lifecycle event.

    Events are appended to regulatory.audit.pipeline_events with CDF enabled,
    ensuring a complete, tamper-evident history of all regulatory data pipeline
    executions.

    Parameters
    ----------
    event_type : str
        One of: PIPELINE_START, PIPELINE_COMPLETE, PIPELINE_FAIL, DQ_CHECK,
        RECONCILIATION, SUBMISSION, RESTATEMENT.
    details : dict
        Context-specific event payload (will be JSON-serialized).
    pipeline_name : str, optional
        Name of the pipeline.
    pipeline_run_id : str, optional
        Unique run identifier.
    job_id : str, optional
        Databricks Job ID.
    severity : str
        Event severity: DEBUG, INFO, WARN, ERROR, CRITICAL.
    source_system : str, optional
        Originating system.
    regulatory_framework : str, optional
        BCBS_239, DORA, or SR_11_7.
    bcbs239_principle : str, optional
        Specific BCBS 239 principle reference.
    correlation_id : str, optional
        ID for tracing related events across pipelines.

    Returns
    -------
    str
        The generated event_id.
    """
    import json

    spark = _get_spark()
    event_id = _generate_uuid()
    user = spark.sql("SELECT current_user()").first()[0]

    record = {
        "event_id": event_id,
        "event_timestamp": _now_utc().isoformat(),
        "event_type": event_type,
        "pipeline_name": pipeline_name,
        "pipeline_run_id": pipeline_run_id,
        "job_id": job_id,
        "severity": severity,
        "details": json.dumps(details),
        "source_system": source_system,
        "user_identity": user,
        "regulatory_framework": regulatory_framework,
        "bcbs239_principle": bcbs239_principle,
        "correlation_id": correlation_id,
    }

    from pyspark.sql import Row
    df = spark.createDataFrame([Row(**record)])
    df.write.format("delta").mode("append").saveAsTable(PIPELINE_EVENTS_TABLE)

    return event_id


# ---------------------------------------------------------------------------
# Agent Compliance Actions
# ---------------------------------------------------------------------------

def log_agent_action(
    agent_name: str,
    action: str,
    details: dict[str, Any],
    agent_version: str | None = None,
    action_status: str = "COMPLETED",
    affected_tables: list[str] | None = None,
    confidence_score: float | None = None,
    escalated_to: str | None = None,
    escalation_reason: str | None = None,
    regulatory_framework: str | None = None,
    correlation_id: str | None = None,
) -> str:
    """
    Log an AI agent compliance action to the immutable audit trail.

    Every action taken by an Agent Bricks agent (DQ remediation, lineage
    validation, anomaly detection, etc.) is recorded with full context
    including confidence scores and escalation decisions. This satisfies
    DORA Art. 12 requirements for ICT risk management transparency and
    SR 11-7 model governance requirements.

    Parameters
    ----------
    agent_name : str
        Agent identifier (e.g., 'dq_remediation_agent').
    action : str
        Action type: DQ_REMEDIATION, LINEAGE_VALIDATION, ANOMALY_DETECTION,
        ESCALATION, REPORT_GENERATION, ICT_INCIDENT_TRIAGE.
    details : dict
        JSON-serializable action payload with inputs, outputs, reasoning.
    agent_version : str, optional
        Semantic version of the agent.
    action_status : str
        Outcome: COMPLETED, FAILED, ESCALATED, TIMEOUT.
    affected_tables : list[str], optional
        UC tables affected by the action.
    confidence_score : float, optional
        Agent confidence (0.0 to 1.0).
    escalated_to : str, optional
        Human reviewer identity if escalated.
    escalation_reason : str, optional
        Reason for escalation.
    regulatory_framework : str, optional
        BCBS_239, DORA, or SR_11_7.
    correlation_id : str, optional
        Correlation ID for cross-referencing.

    Returns
    -------
    str
        The generated action_id.
    """
    import json

    spark = _get_spark()
    action_id = _generate_uuid()

    record = {
        "action_id": action_id,
        "action_timestamp": _now_utc().isoformat(),
        "agent_name": agent_name,
        "agent_version": agent_version,
        "action": action,
        "action_status": action_status,
        "details": json.dumps(details),
        "affected_tables": affected_tables,
        "confidence_score": confidence_score,
        "escalated_to": escalated_to,
        "escalation_reason": escalation_reason,
        "regulatory_framework": regulatory_framework,
        "correlation_id": correlation_id,
    }

    from pyspark.sql import Row
    df = spark.createDataFrame([Row(**record)])
    df.write.format("delta").mode("append").saveAsTable(AGENT_ACTIONS_TABLE)

    return action_id


# ---------------------------------------------------------------------------
# Data Access Logging
# ---------------------------------------------------------------------------

def log_data_access(
    user: str,
    table: str,
    operation: str,
    operation_context: str | None = None,
    regulatory_context: str | None = None,
    query_hash: str | None = None,
    rows_affected: int | None = None,
    data_classification: str | None = None,
    source_audit_id: str | None = None,
) -> str:
    """
    Supplement system.access.audit with regulatory business context.

    Databricks system.access.audit captures platform-level access events.
    This function adds a regulatory-context overlay that maps each access
    to its business purpose (reporting, model validation, supervisory
    request, etc.), data classification, and regulatory framework.

    Parameters
    ----------
    user : str
        Identity of the user or service principal.
    table : str
        Fully qualified UC table name (catalog.schema.table).
    operation : str
        Operation type: SELECT, INSERT, UPDATE, DELETE, MERGE, DESCRIBE, ALTER.
    operation_context : str, optional
        Business context: PIPELINE, INTERACTIVE_QUERY, REPORT_GENERATION,
        AUDIT, EXPORT.
    regulatory_context : str, optional
        Regulatory purpose: BCBS239_REPORTING, DORA_ICT_AUDIT,
        SR117_MODEL_VALIDATION, SUPERVISORY_REQUEST.
    query_hash : str, optional
        SHA-256 hash of the executed SQL.
    rows_affected : int, optional
        Number of rows read or modified.
    data_classification : str, optional
        Data classification: PUBLIC, INTERNAL, CONFIDENTIAL, RESTRICTED.
    source_audit_id : str, optional
        Reference to system.access.audit event for cross-reference.

    Returns
    -------
    str
        The generated access_id.
    """
    spark = _get_spark()
    access_id = _generate_uuid()

    parts = table.split(".")
    catalog_name = parts[0] if len(parts) >= 1 else ""
    schema_name_val = parts[1] if len(parts) >= 2 else ""
    table_name_val = parts[2] if len(parts) >= 3 else table

    record = {
        "access_id": access_id,
        "access_timestamp": _now_utc().isoformat(),
        "user_identity": user,
        "user_ip": None,
        "catalog_name": catalog_name,
        "schema_name": schema_name_val,
        "table_name": table_name_val,
        "operation": operation,
        "operation_context": operation_context,
        "regulatory_context": regulatory_context,
        "query_hash": query_hash,
        "rows_affected": rows_affected,
        "data_classification": data_classification,
        "source_audit_id": source_audit_id,
    }

    from pyspark.sql import Row
    df = spark.createDataFrame([Row(**record)])
    df.write.format("delta").mode("append").saveAsTable(DATA_ACCESS_TABLE)

    return access_id


# ---------------------------------------------------------------------------
# Initialization
# ---------------------------------------------------------------------------

def initialize_audit_tables() -> None:
    """
    Create all audit log tables and the regulatory.audit schema if they do
    not already exist. Idempotent.
    """
    spark = _get_spark()
    spark.sql("CREATE CATALOG IF NOT EXISTS regulatory")
    spark.sql(
        "CREATE SCHEMA IF NOT EXISTS regulatory.audit "
        "COMMENT 'Audit and compliance tables for BCBS 239 / DORA / SR 11-7 regulatory reporting.'"
    )
    spark.sql(PIPELINE_EVENTS_DDL)
    spark.sql(AGENT_ACTIONS_DDL)
    spark.sql(DATA_ACCESS_DDL)


# ---------------------------------------------------------------------------
# Query helpers for downstream dashboards
# ---------------------------------------------------------------------------

def get_pipeline_events(
    event_type: str | None = None,
    severity: str | None = None,
    since: str | None = None,
    limit: int = 100,
):
    """Query pipeline events with optional filters. Returns a DataFrame."""
    spark = _get_spark()
    clauses = []
    if event_type:
        clauses.append(f"event_type = '{event_type}'")
    if severity:
        clauses.append(f"severity = '{severity}'")
    if since:
        clauses.append(f"event_timestamp >= '{since}'")
    where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
    return spark.sql(f"""
        SELECT * FROM {PIPELINE_EVENTS_TABLE}
        {where}
        ORDER BY event_timestamp DESC
        LIMIT {limit}
    """)


def get_agent_escalations(since: str | None = None, limit: int = 50):
    """Query escalated agent actions. Returns a DataFrame."""
    spark = _get_spark()
    since_clause = f"AND action_timestamp >= '{since}'" if since else ""
    return spark.sql(f"""
        SELECT * FROM {AGENT_ACTIONS_TABLE}
        WHERE action_status = 'ESCALATED'
        {since_clause}
        ORDER BY action_timestamp DESC
        LIMIT {limit}
    """)
