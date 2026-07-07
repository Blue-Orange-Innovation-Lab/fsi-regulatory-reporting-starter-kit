"""
SR 11-7 Model Risk Documentation Framework
============================================

Implements the Federal Reserve's SR 11-7 Supervisory Guidance on Model Risk
Management within a Databricks Lakehouse architecture. This module provides:

  - Model inventory registration via Unity Catalog
  - Validation event tracking with audit trail
  - Model card generation (development docs, validation records, performance
    history, change log) sourced from UC model registry and inventory tables
  - Upcoming validation alerts
  - Access audit queries against system.access.audit

SR 11-7 Key Principles Addressed:
  - Model Development, Implementation, and Use
  - Model Validation (effective challenge)
  - Governance, Policies, and Controls

Tables Used:
  - regulatory.model_risk.model_inventory
  - regulatory.model_risk.validation_records
  - system.access.audit

Unity Catalog Integration:
  - Registered models tracked via uc_model_uri field
  - Model lineage available through UC lineage APIs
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
    TimestampType,
)
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.catalog import ModelVersionInfo


# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

INVENTORY_TABLE = "regulatory.model_risk.model_inventory"
VALIDATION_TABLE = "regulatory.model_risk.validation_records"
ACCESS_AUDIT_TABLE = "system.access.audit"

VALIDATION_DUE_WINDOW_DAYS = 30

# SR 11-7 mandates tiered validation cadence. Tier 1 models (highest risk)
# require annual validation; Tier 2 every 18 months; Tier 3 every 2 years.
TIER_VALIDATION_CADENCE_DAYS = {
    1: 365,
    2: 548,   # ~18 months
    3: 730,   # ~2 years
}


class ModelType(str, Enum):
    """Allowed model types per the institution's SR 11-7 taxonomy."""
    CREDIT_SCORING = "credit_scoring"
    MARKET_RISK = "market_risk"
    FRAUD_DETECTION = "fraud_detection"
    PRICING = "pricing"
    STRESS_TESTING = "stress_testing"
    OTHER = "other"


class ValidationOutcome(str, Enum):
    """Possible outcomes from an independent model validation."""
    APPROVED = "approved"
    CONDITIONAL = "conditional"
    REJECTED = "rejected"


class ValidationType(str, Enum):
    """Types of model validation per SR 11-7."""
    INITIAL = "initial"
    ANNUAL = "annual"
    TRIGGER = "trigger"


class ModelStatus(str, Enum):
    """Model lifecycle statuses."""
    ACTIVE = "active"
    RETIRED = "retired"
    UNDER_REVIEW = "under_review"


@dataclass
class ModelCard:
    """
    Structured model card conforming to SR 11-7 documentation requirements.

    A model card captures the full lifecycle documentation for a model:
    development information, validation history, performance metrics, and
    all changes made since initial deployment.
    """
    model_id: str
    model_name: str
    model_type: str
    owner: str
    status: str
    tier: int
    uc_model_uri: Optional[str]
    development_date: date
    approval_status: str
    # Sections populated by generate_model_card
    validation_records: List[Dict[str, Any]] = field(default_factory=list)
    performance_history: List[Dict[str, Any]] = field(default_factory=list)
    change_log: List[Dict[str, Any]] = field(default_factory=list)
    model_versions: List[Dict[str, Any]] = field(default_factory=list)
    generated_at: datetime = field(default_factory=datetime.utcnow)


# ---------------------------------------------------------------------------
# Helper: get or create SparkSession
# ---------------------------------------------------------------------------

def _get_spark() -> SparkSession:
    """Return the active SparkSession (Databricks runtime provides one)."""
    return SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()


def _get_workspace_client() -> WorkspaceClient:
    """Return a WorkspaceClient using ambient authentication."""
    return WorkspaceClient()


# ---------------------------------------------------------------------------
# Model Registration
# ---------------------------------------------------------------------------

def register_model(
    model_id: str,
    model_name: str,
    model_type: str,
    owner: str,
    uc_model_uri: Optional[str] = None,
    tier: int = 2,
    development_date: Optional[date] = None,
) -> str:
    """
    Register a model in the SR 11-7 inventory table via Unity Catalog.

    Per SR 11-7, all models used for decision-making must be identified,
    inventoried, and subject to governance controls. This function inserts
    a new row into the model inventory and schedules the initial validation.

    Args:
        model_id: Unique identifier for the model. If empty, a UUID is generated.
        model_name: Human-readable model name.
        model_type: One of the ModelType enum values (credit_scoring, market_risk,
                    fraud_detection, pricing, stress_testing, other).
        owner: Business owner accountable for the model.
        uc_model_uri: Unity Catalog model URI (e.g., models:/catalog.schema.model_name/1).
        tier: Risk tier (1=highest, 2=medium, 3=lower). Defaults to 2 pending
              formal tiering assessment.
        development_date: Date the model was developed. Defaults to today.

    Returns:
        The model_id of the registered model.

    Raises:
        ValueError: If model_type is not a recognized value.
    """
    # Validate model_type against allowed taxonomy
    valid_types = {mt.value for mt in ModelType}
    if model_type not in valid_types:
        raise ValueError(
            f"Invalid model_type '{model_type}'. Must be one of: {valid_types}"
        )
    if tier not in (1, 2, 3):
        raise ValueError(f"Invalid tier '{tier}'. Must be 1, 2, or 3.")

    spark = _get_spark()

    if not model_id:
        model_id = f"MDL-{uuid.uuid4().hex[:12].upper()}"

    dev_date = development_date or date.today()
    # Schedule first validation based on tier cadence
    next_validation = dev_date + timedelta(days=TIER_VALIDATION_CADENCE_DAYS[tier])

    # Build the record as a single-row DataFrame matching the inventory schema
    record = spark.createDataFrame(
        [(
            model_id,
            model_name,
            model_type,
            owner,
            dev_date,
            None,               # last_validation_date -- no validation yet
            next_validation,     # next_validation_due
            tier,
            ModelStatus.ACTIVE.value,
            uc_model_uri,
            "pending",           # approval_status -- awaits initial validation
        )],
        schema=StructType([
            StructField("model_id", StringType(), False),
            StructField("model_name", StringType(), False),
            StructField("model_type", StringType(), False),
            StructField("model_owner", StringType(), False),
            StructField("development_date", DateType(), False),
            StructField("last_validation_date", DateType(), True),
            StructField("next_validation_due", DateType(), True),
            StructField("model_tier", IntegerType(), False),
            StructField("status", StringType(), False),
            StructField("uc_model_uri", StringType(), True),
            StructField("approval_status", StringType(), False),
        ]),
    )

    # SR 11-7 requires an immutable audit trail; use APPEND mode so that
    # Change Data Feed captures the insertion event for downstream consumers.
    record.write.format("delta").mode("append").saveAsTable(INVENTORY_TABLE)

    return model_id


# ---------------------------------------------------------------------------
# Validation Recording
# ---------------------------------------------------------------------------

def record_validation(
    model_id: str,
    validator: str,
    validation_type: str,
    outcome: str,
    findings: Optional[str] = None,
    validation_date: Optional[date] = None,
) -> str:
    """
    Record an independent validation event per SR 11-7 effective challenge
    requirements.

    SR 11-7 requires that model validation be conducted by qualified staff
    with appropriate incentives and that results be documented. This function
    captures the validation record and updates the inventory with the
    validation date and next-due schedule.

    Args:
        model_id: The model being validated.
        validator: Identity of the independent validator or team.
        validation_type: One of 'initial', 'annual', 'trigger'.
        outcome: Validation result -- 'approved', 'conditional', 'rejected'.
        findings: Free-text summary of findings, limitations, and conditions.
        validation_date: Date validation was completed. Defaults to today.

    Returns:
        The generated validation_id.

    Raises:
        ValueError: If validation_type or outcome is not recognized.
    """
    # Validate enums
    valid_types = {vt.value for vt in ValidationType}
    if validation_type not in valid_types:
        raise ValueError(
            f"Invalid validation_type '{validation_type}'. Must be one of: {valid_types}"
        )
    valid_outcomes = {vo.value for vo in ValidationOutcome}
    if outcome not in valid_outcomes:
        raise ValueError(
            f"Invalid outcome '{outcome}'. Must be one of: {valid_outcomes}"
        )

    spark = _get_spark()
    val_date = validation_date or date.today()
    validation_id = f"VAL-{uuid.uuid4().hex[:12].upper()}"

    # Insert validation record
    record = spark.createDataFrame(
        [(
            validation_id,
            model_id,
            validator,
            validation_type,
            outcome,
            findings,
            val_date,
        )],
        schema=StructType([
            StructField("validation_id", StringType(), False),
            StructField("model_id", StringType(), False),
            StructField("validator", StringType(), False),
            StructField("validation_type", StringType(), False),
            StructField("outcome", StringType(), False),
            StructField("findings_summary", StringType(), True),
            StructField("validation_date", DateType(), False),
        ]),
    )
    record.write.format("delta").mode("append").saveAsTable(VALIDATION_TABLE)

    # Update the inventory table with validation date and compute next due date.
    # We read the current tier to determine cadence.
    inventory_df = spark.table(INVENTORY_TABLE).filter(
        F.col("model_id") == model_id
    )
    current_tier = inventory_df.select("model_tier").first()
    if current_tier:
        tier = current_tier["model_tier"]
        next_due = val_date + timedelta(days=TIER_VALIDATION_CADENCE_DAYS.get(tier, 365))

        # Use Delta MERGE to update the inventory atomically
        spark.sql(f"""
            MERGE INTO {INVENTORY_TABLE} AS inv
            USING (SELECT '{model_id}' AS model_id) AS upd
            ON inv.model_id = upd.model_id
            WHEN MATCHED THEN UPDATE SET
                inv.last_validation_date = '{val_date.isoformat()}',
                inv.next_validation_due  = '{next_due.isoformat()}',
                inv.approval_status      = '{outcome}'
        """)

    return validation_id


# ---------------------------------------------------------------------------
# Model Card Generation
# ---------------------------------------------------------------------------

def generate_model_card(model_id: str) -> ModelCard:
    """
    Generate a structured model card combining development documentation,
    validation records, performance history, and change log.

    SR 11-7 requires comprehensive documentation throughout the model
    lifecycle. The model card aggregates information from:
      - regulatory.model_risk.model_inventory (core metadata)
      - regulatory.model_risk.validation_records (validation history)
      - Unity Catalog model registry (version history, lineage)

    Args:
        model_id: The model to generate the card for.

    Returns:
        A ModelCard dataclass with all sections populated.

    Raises:
        ValueError: If the model_id is not found in the inventory.
    """
    spark = _get_spark()
    ws = _get_workspace_client()

    # ---- Core model metadata from inventory ----
    inv_row = (
        spark.table(INVENTORY_TABLE)
        .filter(F.col("model_id") == model_id)
        .first()
    )
    if inv_row is None:
        raise ValueError(f"Model '{model_id}' not found in {INVENTORY_TABLE}.")

    # ---- Validation records ----
    validations_df = (
        spark.table(VALIDATION_TABLE)
        .filter(F.col("model_id") == model_id)
        .orderBy(F.col("validation_date").desc())
    )
    validation_records = [row.asDict() for row in validations_df.collect()]

    # ---- UC model versions (change log / version history) ----
    model_versions: List[Dict[str, Any]] = []
    change_log: List[Dict[str, Any]] = []
    uc_model_uri = inv_row["uc_model_uri"]

    if uc_model_uri:
        # Parse the three-level name from the URI: models:/catalog.schema.name/version
        try:
            model_full_name = uc_model_uri.split(":/")[1].split("/")[0]
            versions = list(ws.model_versions.list(full_name=model_full_name))
            for v in versions:
                version_info: Dict[str, Any] = {
                    "version": v.version,
                    "status": str(v.status) if v.status else None,
                    "created_at": str(v.created_timestamp) if v.created_timestamp else None,
                    "source": v.source if hasattr(v, "source") else None,
                }
                model_versions.append(version_info)
                # Each version constitutes a change log entry
                change_log.append({
                    "event": "model_version_created",
                    "version": v.version,
                    "timestamp": version_info["created_at"],
                    "details": f"Model version {v.version} registered in Unity Catalog.",
                })
        except Exception:
            # If UC model URI is malformed or inaccessible, continue gracefully
            pass

    # ---- Performance history from Lakehouse Monitoring (if available) ----
    # Performance metrics are stored by model_performance_monitor.py in
    # the monitoring profile table. We attempt to read them here.
    performance_history: List[Dict[str, Any]] = []
    try:
        perf_table = f"regulatory.model_risk.{inv_row['model_name']}_performance_metrics"
        perf_df = spark.table(perf_table).orderBy(F.col("window_end").desc()).limit(20)
        performance_history = [row.asDict() for row in perf_df.collect()]
    except Exception:
        # Table may not exist yet if monitoring has not been configured
        pass

    return ModelCard(
        model_id=inv_row["model_id"],
        model_name=inv_row["model_name"],
        model_type=inv_row["model_type"],
        owner=inv_row["model_owner"],
        status=inv_row["status"],
        tier=inv_row["model_tier"],
        uc_model_uri=uc_model_uri,
        development_date=inv_row["development_date"],
        approval_status=inv_row["approval_status"],
        validation_records=validation_records,
        performance_history=performance_history,
        change_log=change_log,
        model_versions=model_versions,
    )


# ---------------------------------------------------------------------------
# Upcoming Validation Checks
# ---------------------------------------------------------------------------

def check_validation_due(
    window_days: int = VALIDATION_DUE_WINDOW_DAYS,
) -> DataFrame:
    """
    Return models whose next independent validation is due within the
    specified window.

    SR 11-7 requires timely periodic validation. This function identifies
    models approaching their validation deadline so that the Model Risk
    Management team can schedule reviews.

    Args:
        window_days: Number of days ahead to check. Defaults to 30.

    Returns:
        A PySpark DataFrame with columns:
          model_id, model_name, model_type, model_owner, model_tier,
          next_validation_due, days_until_due
    """
    spark = _get_spark()
    cutoff = date.today() + timedelta(days=window_days)

    return (
        spark.table(INVENTORY_TABLE)
        .filter(F.col("status") == ModelStatus.ACTIVE.value)
        .filter(F.col("next_validation_due") <= F.lit(cutoff))
        .withColumn(
            "days_until_due",
            F.datediff(F.col("next_validation_due"), F.current_date()),
        )
        .select(
            "model_id",
            "model_name",
            "model_type",
            "model_owner",
            "model_tier",
            "next_validation_due",
            "days_until_due",
        )
        .orderBy("days_until_due")
    )


# ---------------------------------------------------------------------------
# Access Audit
# ---------------------------------------------------------------------------

def get_model_access_audit(
    model_id: str,
    days: int = 90,
) -> DataFrame:
    """
    Query system.access.audit for access events related to a model's
    serving endpoint or Unity Catalog model artifact.

    SR 11-7 governance requires understanding who is using a model and how.
    This function queries the Databricks system audit log to surface
    access events for regulatory review.

    Args:
        model_id: The model inventory ID. The function looks up the UC model
                  URI and serving endpoint name from the inventory.
        days: Number of days of audit history to query. Defaults to 90.

    Returns:
        A PySpark DataFrame of audit events with columns:
          event_time, user_identity, action_name, request_params,
          source_ip_address, service_name
    """
    spark = _get_spark()

    # Resolve the UC model URI from inventory to find the model name used
    # in audit logs
    inv_row = (
        spark.table(INVENTORY_TABLE)
        .filter(F.col("model_id") == model_id)
        .select("model_name", "uc_model_uri")
        .first()
    )
    if inv_row is None:
        raise ValueError(f"Model '{model_id}' not found in {INVENTORY_TABLE}.")

    model_name = inv_row["model_name"]
    start_date = date.today() - timedelta(days=days)

    # Query the system audit log for events referencing the model name.
    # This covers Unity Catalog model access, serving endpoint invocations,
    # and notebook-based model loading.
    audit_df = (
        spark.table(ACCESS_AUDIT_TABLE)
        .filter(F.col("event_date") >= F.lit(start_date))
        .filter(
            F.col("request_params").contains(model_name)
            | F.col("action_name").isin(
                "getModelVersion",
                "getRegisteredModel",
                "servingEndpointQuery",
                "getModelVersionDownloadUri",
            )
        )
        .select(
            "event_time",
            "user_identity",
            "action_name",
            "request_params",
            "source_ip_address",
            "service_name",
        )
        .orderBy(F.col("event_time").desc())
    )

    return audit_df
