"""
Control Total Reconciliation Framework
=======================================

Audit-ready reconciliation functions for BCBS 239 Principle 7 (Accuracy).
Each function compares pipeline outputs against source-system control totals
or prior-period values, logs results to the regulatory audit table, and
returns a structured result dict suitable for downstream alerting.

Audit table: regulatory.audit.reconciliation_log
"""

from datetime import datetime, timezone
from typing import Optional

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
    TimestampType,
    BooleanType,
)


# ---------------------------------------------------------------------------
# Audit log schema and writer
# ---------------------------------------------------------------------------

_RECONCILIATION_LOG_TABLE = "regulatory.audit.reconciliation_log"

_RECONCILIATION_LOG_SCHEMA = StructType([
    StructField("reconciliation_id", StringType(), False),
    StructField("check_name", StringType(), False),
    StructField("bcbs239_principle", StringType(), False),
    StructField("reporting_date", StringType(), False),
    StructField("entity_id", StringType(), True),
    StructField("source_value", DoubleType(), True),
    StructField("pipeline_value", DoubleType(), True),
    StructField("difference", DoubleType(), True),
    StructField("tolerance", DoubleType(), True),
    StructField("is_within_tolerance", BooleanType(), False),
    StructField("status", StringType(), False),
    StructField("detail", StringType(), True),
    StructField("execution_timestamp", TimestampType(), False),
])


def _write_audit_log(spark: SparkSession, result: dict) -> None:
    """Append a reconciliation result to the audit log table."""
    row = spark.createDataFrame([result], schema=_RECONCILIATION_LOG_SCHEMA)
    row.write.format("delta").mode("append").saveAsTable(_RECONCILIATION_LOG_TABLE)


def _make_reconciliation_id(check_name: str, reporting_date: str, entity_id: str) -> str:
    """Deterministic reconciliation ID for idempotent logging."""
    import hashlib
    raw = f"{check_name}|{reporting_date}|{entity_id}"
    return hashlib.sha256(raw.encode()).hexdigest()[:24]


# ---------------------------------------------------------------------------
# 1. Source control total reconciliation
# ---------------------------------------------------------------------------

def validate_against_source_control_total(
    spark: SparkSession,
    pipeline_df: DataFrame,
    source_control_total: float,
    reporting_date: str,
    entity_id: str = "ALL",
    amount_column: str = "exposure_amount",
    tolerance: float = 0.001,
) -> dict:
    """
    Compare the pipeline-aggregated total for a given entity and reporting
    date against the source system control total.

    BCBS 239 Principle 7 -- Accuracy
    "A bank should establish processes to ensure data accuracy, including
    reconciliation of data between source systems and risk reports."

    Parameters
    ----------
    spark : SparkSession
        Active Spark session.
    pipeline_df : DataFrame
        The pipeline output DataFrame to validate.
    source_control_total : float
        The control total supplied by the upstream source system.
    reporting_date : str
        ISO-format date (YYYY-MM-DD) for the reporting period.
    entity_id : str
        Legal entity scope. Use "ALL" for group-wide reconciliation.
    amount_column : str
        Column name containing the monetary amount to aggregate.
    tolerance : float
        Maximum acceptable relative difference (default 0.001 = 0.1%).

    Returns
    -------
    dict
        Audit-ready result with pass/fail status, values, and metadata.
    """
    now = datetime.now(timezone.utc)

    # Aggregate pipeline total
    agg_row = pipeline_df.agg(F.sum(F.col(amount_column)).alias("total")).collect()[0]
    pipeline_total = float(agg_row["total"]) if agg_row["total"] is not None else 0.0

    # Calculate difference
    if source_control_total != 0:
        relative_diff = abs(pipeline_total - source_control_total) / abs(source_control_total)
    else:
        relative_diff = abs(pipeline_total)

    is_within = relative_diff <= tolerance

    result = {
        "reconciliation_id": _make_reconciliation_id(
            "source_control_total", reporting_date, entity_id
        ),
        "check_name": "source_control_total",
        "bcbs239_principle": "Principle 7 - Accuracy",
        "reporting_date": reporting_date,
        "entity_id": entity_id,
        "source_value": source_control_total,
        "pipeline_value": pipeline_total,
        "difference": pipeline_total - source_control_total,
        "tolerance": tolerance,
        "is_within_tolerance": is_within,
        "status": "PASS" if is_within else "FAIL",
        "detail": (
            f"Relative difference {relative_diff:.6f} "
            f"({'within' if is_within else 'exceeds'} "
            f"tolerance {tolerance:.4f})"
        ),
        "execution_timestamp": now,
    }

    _write_audit_log(spark, result)
    return result


# ---------------------------------------------------------------------------
# 2. Consolidated vs. solo entity reconciliation
# ---------------------------------------------------------------------------

def reconcile_consolidated_vs_solo(
    spark: SparkSession,
    consolidated_df: DataFrame,
    solo_df: DataFrame,
    eliminations_df: Optional[DataFrame],
    reporting_date: str,
    group_entity_id: str,
    amount_column: str = "exposure_amount",
    tolerance: float = 0.001,
) -> dict:
    """
    Verify that the consolidated group total equals the sum of solo entity
    totals minus intragroup eliminations.

    BCBS 239 Principle 8 -- Comprehensiveness
    "Risk data should be comprehensive, covering all material risks and
    all entities within the banking group."

    Formula validated:
        Consolidated = SUM(Solo entities) - Eliminations

    Parameters
    ----------
    spark : SparkSession
        Active Spark session.
    consolidated_df : DataFrame
        Group-level consolidated exposure DataFrame.
    solo_df : DataFrame
        DataFrame containing solo entity exposures (all subsidiaries).
    eliminations_df : DataFrame or None
        DataFrame of intragroup elimination amounts. If None, eliminations
        are assumed to be zero.
    reporting_date : str
        ISO-format reporting date.
    group_entity_id : str
        Identifier for the consolidated group entity.
    amount_column : str
        Column containing the monetary amount.
    tolerance : float
        Maximum acceptable relative difference (default 0.1%).

    Returns
    -------
    dict
        Audit-ready result dict.
    """
    now = datetime.now(timezone.utc)

    # Aggregate each component
    consol_row = consolidated_df.agg(
        F.sum(F.col(amount_column)).alias("total")
    ).collect()[0]
    consolidated_total = float(consol_row["total"]) if consol_row["total"] else 0.0

    solo_row = solo_df.agg(
        F.sum(F.col(amount_column)).alias("total")
    ).collect()[0]
    solo_total = float(solo_row["total"]) if solo_row["total"] else 0.0

    elimination_total = 0.0
    if eliminations_df is not None:
        elim_row = eliminations_df.agg(
            F.sum(F.col(amount_column)).alias("total")
        ).collect()[0]
        elimination_total = float(elim_row["total"]) if elim_row["total"] else 0.0

    expected_consolidated = solo_total - elimination_total

    if expected_consolidated != 0:
        relative_diff = abs(consolidated_total - expected_consolidated) / abs(expected_consolidated)
    else:
        relative_diff = abs(consolidated_total)

    is_within = relative_diff <= tolerance

    result = {
        "reconciliation_id": _make_reconciliation_id(
            "consolidated_vs_solo", reporting_date, group_entity_id
        ),
        "check_name": "consolidated_vs_solo",
        "bcbs239_principle": "Principle 8 - Comprehensiveness",
        "reporting_date": reporting_date,
        "entity_id": group_entity_id,
        "source_value": expected_consolidated,
        "pipeline_value": consolidated_total,
        "difference": consolidated_total - expected_consolidated,
        "tolerance": tolerance,
        "is_within_tolerance": is_within,
        "status": "PASS" if is_within else "FAIL",
        "detail": (
            f"Consolidated={consolidated_total:,.2f}, "
            f"Sum(Solo)={solo_total:,.2f}, "
            f"Eliminations={elimination_total:,.2f}, "
            f"Expected={expected_consolidated:,.2f}, "
            f"Relative diff={relative_diff:.6f}"
        ),
        "execution_timestamp": now,
    }

    _write_audit_log(spark, result)
    return result


# ---------------------------------------------------------------------------
# 3. Temporal consistency validation
# ---------------------------------------------------------------------------

def validate_temporal_consistency(
    spark: SparkSession,
    current_df: DataFrame,
    prior_df: DataFrame,
    reporting_date: str,
    prior_reporting_date: str,
    entity_id: str = "ALL",
    amount_column: str = "exposure_amount",
    threshold: float = 0.20,
) -> dict:
    """
    Check that today's aggregate exposure is within an acceptable threshold
    of the prior day's value. Large day-over-day swings may indicate data
    feed issues rather than genuine market moves.

    BCBS 239 Principle 7 -- Accuracy / Principle 10 -- Frequency
    Supports both accuracy validation (unexpected jumps) and frequency
    monitoring (detecting stale or missing feeds).

    Parameters
    ----------
    spark : SparkSession
        Active Spark session.
    current_df : DataFrame
        Current reporting period exposure DataFrame.
    prior_df : DataFrame
        Prior reporting period exposure DataFrame.
    reporting_date : str
        Current ISO-format reporting date.
    prior_reporting_date : str
        Prior ISO-format reporting date.
    entity_id : str
        Entity scope for the check.
    amount_column : str
        Column containing the monetary amount.
    threshold : float
        Maximum acceptable relative day-over-day change (default 20%).

    Returns
    -------
    dict
        Audit-ready result dict.
    """
    now = datetime.now(timezone.utc)

    current_row = current_df.agg(
        F.sum(F.col(amount_column)).alias("total")
    ).collect()[0]
    current_total = float(current_row["total"]) if current_row["total"] else 0.0

    prior_row = prior_df.agg(
        F.sum(F.col(amount_column)).alias("total")
    ).collect()[0]
    prior_total = float(prior_row["total"]) if prior_row["total"] else 0.0

    if prior_total != 0:
        relative_change = abs(current_total - prior_total) / abs(prior_total)
    else:
        # If prior is zero and current is non-zero, flag it
        relative_change = 1.0 if current_total != 0 else 0.0

    is_within = relative_change <= threshold

    result = {
        "reconciliation_id": _make_reconciliation_id(
            "temporal_consistency", reporting_date, entity_id
        ),
        "check_name": "temporal_consistency",
        "bcbs239_principle": "Principle 7 - Accuracy, Principle 10 - Frequency",
        "reporting_date": reporting_date,
        "entity_id": entity_id,
        "source_value": prior_total,
        "pipeline_value": current_total,
        "difference": current_total - prior_total,
        "tolerance": threshold,
        "is_within_tolerance": is_within,
        "status": "PASS" if is_within else "FAIL",
        "detail": (
            f"T={reporting_date} total={current_total:,.2f}, "
            f"T-1={prior_reporting_date} total={prior_total:,.2f}, "
            f"Day-over-day change={relative_change:.4%} "
            f"({'within' if is_within else 'exceeds'} "
            f"threshold {threshold:.0%})"
        ),
        "execution_timestamp": now,
    }

    _write_audit_log(spark, result)
    return result
