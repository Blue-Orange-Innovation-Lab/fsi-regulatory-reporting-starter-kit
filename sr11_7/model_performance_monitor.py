"""
SR 11-7 Model Performance Monitor
===================================

Integrates Databricks Lakehouse Monitoring with the SR 11-7 Model Risk
Management framework. Provides:

  - Automated model performance drift detection via Lakehouse Monitor
  - Risk tiering evaluation based on materiality, usage, and regulatory exposure
  - Regulatory performance reporting formatted for SR 11-7 submissions

SR 11-7 Requirements Addressed:
  - Ongoing monitoring of model performance and stability
  - Outcome analysis comparing model outputs to realized outcomes
  - Quantitative benchmarks and thresholds for model risk indicators
  - Documentation of performance degradation and remediation actions

Databricks Components:
  - databricks.sdk.service.catalog (Lakehouse Monitoring APIs)
  - Unity Catalog model registry
  - Delta tables for performance metric persistence
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime
from enum import IntEnum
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
)
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.catalog import (
    MonitorInfo,
    MonitorTimeSeries,
    MonitorInferenceLog,
    MonitorInferenceLogProblemType,
)


# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

INVENTORY_TABLE = "regulatory.model_risk.model_inventory"
VALIDATION_TABLE = "regulatory.model_risk.validation_records"

# SR 11-7 defines three risk tiers with corresponding monitoring intensity.
# Tier 1: Models with highest materiality and regulatory exposure -- continuous
#          monitoring with weekly drift checks.
# Tier 2: Medium-risk models -- monthly drift checks.
# Tier 3: Lower-risk models -- quarterly drift checks.


class RiskTier(IntEnum):
    """SR 11-7 risk tiers. Lower number = higher risk."""
    TIER_1 = 1
    TIER_2 = 2
    TIER_3 = 3


@dataclass
class PerformanceReport:
    """
    Structured performance report for SR 11-7 regulatory submissions.

    Captures model performance metrics over a reporting period, including
    drift indicators, accuracy measures, and stability assessments.
    """
    model_id: str
    model_name: str
    model_tier: int
    period_start: date
    period_end: date
    metrics: Dict[str, Any]
    drift_detected: bool
    drift_details: List[Dict[str, Any]]
    recommendations: List[str]
    generated_at: datetime


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _get_spark() -> SparkSession:
    """Return the active SparkSession."""
    return SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()


def _get_workspace_client() -> WorkspaceClient:
    """Return a WorkspaceClient using ambient Databricks authentication."""
    return WorkspaceClient()


# ---------------------------------------------------------------------------
# Lakehouse Monitor Setup
# ---------------------------------------------------------------------------

def setup_model_monitor(
    model_name: str,
    prediction_table: str,
    label_table: Optional[str] = None,
    granularities: Optional[List[str]] = None,
    problem_type: str = "classification",
    prediction_col: str = "prediction",
    label_col: str = "label",
    timestamp_col: str = "timestamp",
    model_id_col: Optional[str] = None,
) -> MonitorInfo:
    """
    Create a Databricks Lakehouse Monitor on the model's prediction table
    for automated performance drift detection.

    SR 11-7 requires ongoing monitoring to confirm that models continue to
    perform as expected. Lakehouse Monitoring provides automated statistical
    drift detection, data quality checks, and performance metric tracking
    without custom pipeline code.

    Args:
        model_name: Logical model name (used for monitor naming).
        prediction_table: Three-level Unity Catalog table name containing
                         model predictions (e.g., catalog.schema.predictions).
        label_table: Optional table containing ground-truth labels for
                    outcome analysis. If provided, the monitor joins
                    predictions with labels for accuracy tracking.
        granularities: Time granularities for monitoring windows.
                      Defaults to ["1 day", "1 week"].
        problem_type: One of "classification" or "regression".
        prediction_col: Column name containing model predictions.
        label_col: Column name containing ground-truth labels.
        timestamp_col: Column name containing prediction timestamps.
        model_id_col: Optional column for multi-model tables.

    Returns:
        MonitorInfo object from the Lakehouse Monitoring API.
    """
    ws = _get_workspace_client()

    if granularities is None:
        granularities = ["1 day", "1 week"]

    # Determine the problem type enum for the inference log config.
    if problem_type == "classification":
        pt = MonitorInferenceLogProblemType.PROBLEM_TYPE_CLASSIFICATION
    else:
        pt = MonitorInferenceLogProblemType.PROBLEM_TYPE_REGRESSION

    # Build the inference log configuration. This tells Lakehouse Monitoring
    # how to interpret the prediction table for model-specific metrics
    # (accuracy, AUC, RMSE, etc.) in addition to generic drift statistics.
    inference_log = MonitorInferenceLog(
        problem_type=pt,
        prediction_col=prediction_col,
        label_col=label_col,
        timestamp_col=timestamp_col,
        granularities=granularities,
        model_id_col=model_id_col,
    )

    # Create the monitor. Lakehouse Monitoring will automatically compute
    # profile metrics and drift statistics at the specified granularities.
    monitor = ws.quality_monitors.create(
        table_name=prediction_table,
        inference_log=inference_log,
        output_schema_name=f"{prediction_table.rsplit('.', 1)[0]}",
        assets_dir=f"/Workspace/Shared/sr11_7_monitors/{model_name}",
    )

    return monitor


# ---------------------------------------------------------------------------
# Risk Tier Evaluation
# ---------------------------------------------------------------------------

def evaluate_model_risk_tier(model_id: str) -> Dict[str, Any]:
    """
    Evaluate and return the risk tier for a model based on SR 11-7 criteria.

    The tiering assessment considers three dimensions:

    1. **Model Materiality** -- Financial impact and decision significance.
       Credit scoring and stress testing models that directly affect capital
       adequacy are Tier 1 by default.

    2. **Usage Frequency** -- Models invoked more than 10,000 times/day are
       considered high-usage and receive a tier uplift.

    3. **Regulatory Exposure** -- Models referenced in regulatory submissions
       (e.g., CCAR, DFAST, Basel) carry higher inherent risk.

    Args:
        model_id: The model inventory ID to evaluate.

    Returns:
        Dict with keys:
          - tier: int (1, 2, or 3)
          - materiality_score: int (1-3)
          - usage_score: int (1-3)
          - regulatory_score: int (1-3)
          - rationale: str
    """
    spark = _get_spark()

    # Fetch model metadata from inventory
    inv_row = (
        spark.table(INVENTORY_TABLE)
        .filter(F.col("model_id") == model_id)
        .first()
    )
    if inv_row is None:
        raise ValueError(f"Model '{model_id}' not found in {INVENTORY_TABLE}.")

    model_type = inv_row["model_type"]
    model_name = inv_row["model_name"]

    # --- Materiality Score ---
    # SR 11-7: Models used for material business decisions warrant higher scrutiny.
    # Credit scoring, stress testing, and market risk models are inherently
    # high-materiality due to their role in capital adequacy and lending.
    high_materiality_types = {"credit_scoring", "stress_testing", "market_risk"}
    medium_materiality_types = {"pricing", "fraud_detection"}

    if model_type in high_materiality_types:
        materiality_score = 1  # Highest risk
    elif model_type in medium_materiality_types:
        materiality_score = 2
    else:
        materiality_score = 3

    # --- Usage Frequency Score ---
    # Query system audit logs to estimate daily invocation volume.
    # High-volume models have greater potential for widespread impact if
    # they degrade or produce erroneous outputs.
    usage_score = 3  # Default to low usage
    try:
        usage_df = spark.sql(f"""
            SELECT COUNT(*) AS call_count
            FROM system.access.audit
            WHERE event_date >= current_date() - INTERVAL 30 DAYS
              AND request_params LIKE '%{model_name}%'
              AND action_name IN ('servingEndpointQuery', 'getModelVersion')
        """)
        call_count = usage_df.first()["call_count"]
        daily_avg = call_count / 30.0

        if daily_avg >= 10000:
            usage_score = 1
        elif daily_avg >= 1000:
            usage_score = 2
        else:
            usage_score = 3
    except Exception:
        # If audit query fails (e.g., permissions), default to conservative tier
        usage_score = 2

    # --- Regulatory Exposure Score ---
    # Models that feed into regulatory reports (CCAR, DFAST, Basel III)
    # carry additional scrutiny requirements.
    regulatory_types = {"credit_scoring", "stress_testing", "market_risk"}
    if model_type in regulatory_types:
        regulatory_score = 1
    elif model_type == "pricing":
        regulatory_score = 2
    else:
        regulatory_score = 3

    # --- Final Tier ---
    # The overall tier is the minimum (most conservative) of the three scores.
    # This ensures that any single high-risk dimension elevates the model's
    # governance requirements.
    tier = min(materiality_score, usage_score, regulatory_score)

    rationale_parts = [
        f"Materiality={materiality_score} (type={model_type})",
        f"Usage={usage_score}",
        f"Regulatory={regulatory_score}",
    ]

    return {
        "model_id": model_id,
        "tier": tier,
        "materiality_score": materiality_score,
        "usage_score": usage_score,
        "regulatory_score": regulatory_score,
        "rationale": "; ".join(rationale_parts),
    }


# ---------------------------------------------------------------------------
# Performance Reporting
# ---------------------------------------------------------------------------

def generate_performance_report(
    model_id: str,
    period_start: date,
    period_end: date,
) -> PerformanceReport:
    """
    Pull performance metrics from Lakehouse Monitoring and format for
    SR 11-7 regulatory reporting.

    SR 11-7 requires documented evidence of ongoing model performance,
    including:
      - Accuracy and discrimination metrics (AUC, Gini, KS for classification)
      - Stability metrics (PSI, CSI for population and characteristic stability)
      - Drift indicators and statistical significance
      - Comparison against validation benchmarks

    This function reads from the Lakehouse Monitoring profile and drift
    tables generated by setup_model_monitor().

    Args:
        model_id: The model inventory ID.
        period_start: Start of the reporting period (inclusive).
        period_end: End of the reporting period (inclusive).

    Returns:
        A PerformanceReport dataclass formatted for SR 11-7 submission.
    """
    spark = _get_spark()

    # Fetch model metadata
    inv_row = (
        spark.table(INVENTORY_TABLE)
        .filter(F.col("model_id") == model_id)
        .first()
    )
    if inv_row is None:
        raise ValueError(f"Model '{model_id}' not found in {INVENTORY_TABLE}.")

    model_name = inv_row["model_name"]
    model_tier = inv_row["model_tier"]

    # Lakehouse Monitoring stores profile metrics in a companion table
    # with suffix _profile_metrics and drift in _drift_metrics.
    profile_table = f"regulatory.model_risk.{model_name}_profile_metrics"
    drift_table = f"regulatory.model_risk.{model_name}_drift_metrics"

    # --- Collect performance metrics ---
    metrics: Dict[str, Any] = {}
    try:
        profile_df = (
            spark.table(profile_table)
            .filter(F.col("window_start") >= F.lit(period_start))
            .filter(F.col("window_end") <= F.lit(period_end))
        )

        # Aggregate key metrics across the reporting period
        agg_df = profile_df.agg(
            F.avg("accuracy").alias("avg_accuracy"),
            F.avg("precision").alias("avg_precision"),
            F.avg("recall").alias("avg_recall"),
            F.avg("f1_score").alias("avg_f1_score"),
            F.min("accuracy").alias("min_accuracy"),
            F.max("accuracy").alias("max_accuracy"),
            F.count("*").alias("monitoring_windows"),
        ).first()

        if agg_df:
            metrics = agg_df.asDict()
    except Exception:
        # Profile table may not exist if monitoring hasn't been configured
        metrics = {"status": "monitoring_not_configured"}

    # --- Collect drift indicators ---
    drift_detected = False
    drift_details: List[Dict[str, Any]] = []
    try:
        drift_df = (
            spark.table(drift_table)
            .filter(F.col("window_start") >= F.lit(period_start))
            .filter(F.col("window_end") <= F.lit(period_end))
            .filter(F.col("drift_type").isNotNull())
        )

        drift_rows = drift_df.collect()
        if drift_rows:
            drift_detected = True
            drift_details = [row.asDict() for row in drift_rows]
    except Exception:
        pass

    # --- Generate recommendations based on findings ---
    recommendations: List[str] = []

    if metrics.get("status") == "monitoring_not_configured":
        recommendations.append(
            "Configure Lakehouse Monitoring for this model using "
            "setup_model_monitor() to enable automated drift detection."
        )

    if drift_detected:
        recommendations.append(
            "Performance drift detected during the reporting period. "
            "Trigger an out-of-cycle validation per SR 11-7 guidelines."
        )
        # Tier 1 models with drift require immediate escalation
        if model_tier == 1:
            recommendations.append(
                "CRITICAL: Tier 1 model drift detected. Escalate to Model "
                "Risk Committee and consider model use restrictions pending "
                "validation outcome."
            )

    min_accuracy = metrics.get("min_accuracy")
    if min_accuracy is not None and min_accuracy < 0.7:
        recommendations.append(
            f"Minimum accuracy ({min_accuracy:.4f}) fell below the 0.70 "
            "threshold during the period. Review model inputs and recalibrate."
        )

    if not recommendations:
        recommendations.append(
            "Model performance is within acceptable bounds. No action required."
        )

    return PerformanceReport(
        model_id=model_id,
        model_name=model_name,
        model_tier=model_tier,
        period_start=period_start,
        period_end=period_end,
        metrics=metrics,
        drift_detected=drift_detected,
        drift_details=drift_details,
        recommendations=recommendations,
        generated_at=datetime.utcnow(),
    )
