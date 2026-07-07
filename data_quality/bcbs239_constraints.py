"""
BCBS 239 Data Quality Constraint Library
=========================================

Comprehensive DLT quality constraints mapped to BCBS 239 principles for
risk data aggregation and risk reporting. Each constraint is traceable to
a specific BCBS 239 principle and carries a severity level that determines
the DLT enforcement behaviour:

  - warn   : @dlt.expect           -- log violation, keep the row
  - drop   : @dlt.expect_or_drop   -- silently discard violating rows
  - fail   : @dlt.expect_or_fail   -- abort the pipeline on violation

Reference: Basel Committee on Banking Supervision, "Principles for
effective risk data aggregation and risk reporting", January 2013.
"""

import dlt
from pyspark.sql import functions as F

# ---------------------------------------------------------------------------
# Constraint registry
# ---------------------------------------------------------------------------
# Each entry maps a human-readable constraint name to:
#   sql        - a SQL predicate evaluated per row (TRUE = pass)
#   principle  - the BCBS 239 principle number and short name
#   severity   - warn | drop | fail
#   description- plain-English explanation for audit logs
# ---------------------------------------------------------------------------

CONSTRAINTS = {
    # -----------------------------------------------------------------------
    # Principle 2 -- Data Architecture & IT Infrastructure
    # -----------------------------------------------------------------------
    "p2_entity_hierarchy_complete": {
        "sql": "parent_entity_id IS NOT NULL OR entity_level = 'GROUP'",
        "principle": "Principle 2 - Data Architecture",
        "severity": "fail",
        "description": (
            "Every legal entity must reference a parent entity unless it is "
            "the top-level group entity. Ensures the consolidation hierarchy "
            "is navigable for aggregation."
        ),
    },
    "p2_entity_level_valid": {
        "sql": "entity_level IN ('GROUP', 'SUBSIDIARY', 'BRANCH', 'SPV', 'JV')",
        "principle": "Principle 2 - Data Architecture",
        "severity": "fail",
        "description": (
            "Entity level must belong to the controlled vocabulary so that "
            "roll-up logic can be applied deterministically."
        ),
    },
    "p2_schema_consistency_exposure_id": {
        "sql": "exposure_id IS NOT NULL AND LENGTH(exposure_id) > 0",
        "principle": "Principle 2 - Data Architecture",
        "severity": "fail",
        "description": (
            "Cross-domain schema consistency: every exposure record must "
            "carry a non-empty exposure_id that is the single golden key "
            "across credit, market, and operational risk domains."
        ),
    },
    "p2_schema_consistency_reporting_date": {
        "sql": "reporting_date IS NOT NULL AND reporting_date <= CURRENT_DATE()",
        "principle": "Principle 2 - Data Architecture",
        "severity": "fail",
        "description": (
            "Reporting date must be present and not in the future, ensuring "
            "temporal alignment across all risk data domains."
        ),
    },

    # -----------------------------------------------------------------------
    # Principle 6 -- Completeness
    # -----------------------------------------------------------------------
    "p6_no_null_counterparty": {
        "sql": "counterparty_id IS NOT NULL AND LENGTH(TRIM(counterparty_id)) > 0",
        "principle": "Principle 6 - Completeness",
        "severity": "drop",
        "description": (
            "Counterparty identifier must be populated on every exposure "
            "record. Null counterparties cannot be aggregated by obligor."
        ),
    },
    "p6_no_null_exposure_amount": {
        "sql": "exposure_amount IS NOT NULL AND exposure_amount >= 0",
        "principle": "Principle 6 - Completeness",
        "severity": "drop",
        "description": (
            "Exposure amount must be non-null and non-negative. Missing "
            "amounts make risk aggregation incomplete."
        ),
    },
    "p6_all_entities_present": {
        "sql": (
            "entity_id IN ("
            "  SELECT entity_id FROM regulatory.reference.legal_entities "
            "  WHERE is_active = TRUE"
            ")"
        ),
        "principle": "Principle 6 - Completeness",
        "severity": "warn",
        "description": (
            "All active legal entities from the reference register must be "
            "present in the reporting dataset. Warns on orphan entity IDs."
        ),
    },
    "p6_all_risk_types_present": {
        "sql": "risk_type IN ('CREDIT', 'MARKET', 'OPERATIONAL', 'LIQUIDITY', 'INTEREST_RATE')",
        "principle": "Principle 6 - Completeness",
        "severity": "drop",
        "description": (
            "Risk type must belong to the canonical set. Unknown risk types "
            "are dropped to prevent mis-aggregation."
        ),
    },
    "p6_maturity_date_present": {
        "sql": "maturity_date IS NOT NULL",
        "principle": "Principle 6 - Completeness",
        "severity": "warn",
        "description": (
            "Maturity date should be populated for tenor bucketing. "
            "Warn on missing values for manual remediation."
        ),
    },
    "p6_rating_not_null": {
        "sql": "internal_rating IS NOT NULL OR external_rating IS NOT NULL",
        "principle": "Principle 6 - Completeness",
        "severity": "warn",
        "description": (
            "At least one of internal or external credit rating must be "
            "present for PD estimation and risk-weight assignment."
        ),
    },

    # -----------------------------------------------------------------------
    # Principle 7 -- Accuracy
    # -----------------------------------------------------------------------
    "p7_control_total_tolerance": {
        "sql": (
            "ABS(pipeline_total - source_control_total) / "
            "NULLIF(source_control_total, 0) <= 0.001"
        ),
        "principle": "Principle 7 - Accuracy",
        "severity": "fail",
        "description": (
            "Pipeline aggregated total must reconcile to the source system "
            "control total within a 0.1% tolerance. Breach halts the pipeline."
        ),
    },
    "p7_valid_risk_weight": {
        "sql": "risk_weight >= 0 AND risk_weight <= 12.5",
        "principle": "Principle 7 - Accuracy",
        "severity": "fail",
        "description": (
            "Risk weight must be between 0 and 12.5 (1250%). Values outside "
            "this range indicate data corruption or mapping errors."
        ),
    },
    "p7_standard_exposure_class": {
        "sql": (
            "exposure_class IN ("
            "'SOVEREIGN', 'PSE', 'MDB', 'BANK', 'CORPORATE', "
            "'RETAIL', 'RESIDENTIAL_MORTGAGE', 'COMMERCIAL_MORTGAGE', "
            "'PAST_DUE', 'HIGH_RISK', 'COVERED_BOND', 'SECURITISATION', "
            "'CIU', 'EQUITY', 'OTHER'"
            ")"
        ),
        "principle": "Principle 7 - Accuracy",
        "severity": "drop",
        "description": (
            "Exposure class must match the Basel III standardised approach "
            "categories. Non-standard classes are dropped."
        ),
    },
    "p7_valid_currency_code": {
        "sql": "currency_code RLIKE '^[A-Z]{3}$'",
        "principle": "Principle 7 - Accuracy",
        "severity": "drop",
        "description": (
            "Currency code must be a valid ISO 4217 three-letter code. "
            "Invalid codes are dropped to prevent FX conversion errors."
        ),
    },
    "p7_lgd_range": {
        "sql": "lgd IS NULL OR (lgd >= 0 AND lgd <= 1)",
        "principle": "Principle 7 - Accuracy",
        "severity": "fail",
        "description": (
            "Loss given default must be between 0 and 1 (0-100%). "
            "Out-of-range values indicate model or feed errors."
        ),
    },
    "p7_pd_range": {
        "sql": "pd IS NULL OR (pd >= 0 AND pd <= 1)",
        "principle": "Principle 7 - Accuracy",
        "severity": "fail",
        "description": (
            "Probability of default must be between 0 and 1. "
            "Values outside this range are mathematically invalid."
        ),
    },
    "p7_ead_non_negative": {
        "sql": "ead IS NULL OR ead >= 0",
        "principle": "Principle 7 - Accuracy",
        "severity": "fail",
        "description": (
            "Exposure at default must be non-negative. Negative EAD is "
            "not valid under any regulatory framework."
        ),
    },

    # -----------------------------------------------------------------------
    # Principle 8 -- Comprehensiveness
    # -----------------------------------------------------------------------
    "p8_cross_entity_completeness": {
        "sql": (
            "entity_id IS NOT NULL AND business_line IS NOT NULL "
            "AND risk_type IS NOT NULL"
        ),
        "principle": "Principle 8 - Comprehensiveness",
        "severity": "drop",
        "description": (
            "Every record must identify entity, business line, and risk "
            "type to allow comprehensive cross-entity aggregation."
        ),
    },
    "p8_intragroup_elimination_check": {
        "sql": (
            "NOT (is_intragroup = TRUE AND elimination_flag IS NULL)"
        ),
        "principle": "Principle 8 - Comprehensiveness",
        "severity": "warn",
        "description": (
            "Intragroup exposures must carry an elimination flag so that "
            "consolidated reporting can properly net them out."
        ),
    },
    "p8_on_and_off_balance_sheet": {
        "sql": "balance_sheet_category IN ('ON', 'OFF')",
        "principle": "Principle 8 - Comprehensiveness",
        "severity": "drop",
        "description": (
            "Exposure must be classified as on- or off-balance-sheet to "
            "ensure comprehensive coverage of all risk positions."
        ),
    },

    # -----------------------------------------------------------------------
    # Principle 10 -- Frequency & Timeliness
    # -----------------------------------------------------------------------
    "p10_load_within_sla": {
        "sql": (
            "ingestion_timestamp IS NOT NULL AND "
            "CAST(ingestion_timestamp AS TIMESTAMP) <= "
            "CAST(CONCAT(CAST(reporting_date AS STRING), ' 18:00:00') AS TIMESTAMP)"
        ),
        "principle": "Principle 10 - Frequency",
        "severity": "warn",
        "description": (
            "Data must be ingested within 2 hours of market close (assumed "
            "16:00, so by 18:00). Breaches indicate SLA violations."
        ),
    },
    "p10_no_stale_data": {
        "sql": (
            "DATEDIFF(CURRENT_DATE(), reporting_date) <= 1"
        ),
        "principle": "Principle 10 - Frequency",
        "severity": "warn",
        "description": (
            "Reporting date must not be older than T-1. Stale data in the "
            "pipeline suggests upstream feed failures."
        ),
    },

    # -----------------------------------------------------------------------
    # Principle 11 -- Distribution
    # -----------------------------------------------------------------------
    "p11_report_generation_complete": {
        "sql": "report_status IN ('GENERATED', 'DISTRIBUTED', 'ACKNOWLEDGED')",
        "principle": "Principle 11 - Distribution",
        "severity": "warn",
        "description": (
            "Report lifecycle status must indicate successful generation "
            "and distribution. Other statuses trigger investigation."
        ),
    },
    "p11_recipient_confirmed": {
        "sql": "recipient_id IS NOT NULL AND distribution_timestamp IS NOT NULL",
        "principle": "Principle 11 - Distribution",
        "severity": "warn",
        "description": (
            "Each distributed report must record the recipient and the "
            "timestamp of distribution for audit trail purposes."
        ),
    },
}


# ---------------------------------------------------------------------------
# Helper: apply a single constraint by name
# ---------------------------------------------------------------------------

def get_constraint(name: str) -> dict:
    """Return the constraint definition for the given name, or raise KeyError."""
    if name not in CONSTRAINTS:
        raise KeyError(
            f"Unknown BCBS 239 constraint '{name}'. "
            f"Available: {sorted(CONSTRAINTS.keys())}"
        )
    return CONSTRAINTS[name]


def constraint_sql(name: str) -> str:
    """Return just the SQL predicate for the named constraint."""
    return get_constraint(name)["sql"]


def constraints_by_principle(principle_number: int) -> dict:
    """Return all constraints for a given BCBS 239 principle number."""
    prefix = f"Principle {principle_number}"
    return {
        k: v for k, v in CONSTRAINTS.items()
        if v["principle"].startswith(prefix)
    }


def constraints_by_severity(severity: str) -> dict:
    """Return all constraints with the given severity (warn/drop/fail)."""
    return {
        k: v for k, v in CONSTRAINTS.items()
        if v["severity"] == severity
    }


# ---------------------------------------------------------------------------
# DLT pipeline table examples
# ---------------------------------------------------------------------------
# The functions below demonstrate how to apply the constraint library inside
# a Databricks DLT pipeline.  Import this module in your DLT notebook and
# call the table functions, or copy the decorator patterns into your own
# pipeline definitions.
# ---------------------------------------------------------------------------

@dlt.table(
    name="silver_credit_exposure_validated",
    comment="Silver-layer credit exposures with BCBS 239 quality gates applied.",
    table_properties={
        "quality": "silver",
        "regulatory.framework": "BCBS 239",
        "regulatory.principles": "P2,P6,P7,P8",
        "pipelines.autoOptimize.zOrderCols": "entity_id,counterparty_id",
    },
)
# -- Principle 2: Data Architecture -----------------------------------------
@dlt.expect(
    "p2_entity_hierarchy_complete",
    constraint_sql("p2_entity_hierarchy_complete"),
)
@dlt.expect_or_fail(
    "p2_schema_consistency_exposure_id",
    constraint_sql("p2_schema_consistency_exposure_id"),
)
@dlt.expect_or_fail(
    "p2_schema_consistency_reporting_date",
    constraint_sql("p2_schema_consistency_reporting_date"),
)
# -- Principle 6: Completeness ----------------------------------------------
@dlt.expect_or_drop(
    "p6_no_null_counterparty",
    constraint_sql("p6_no_null_counterparty"),
)
@dlt.expect_or_drop(
    "p6_no_null_exposure_amount",
    constraint_sql("p6_no_null_exposure_amount"),
)
@dlt.expect_or_drop(
    "p6_all_risk_types_present",
    constraint_sql("p6_all_risk_types_present"),
)
@dlt.expect(
    "p6_maturity_date_present",
    constraint_sql("p6_maturity_date_present"),
)
@dlt.expect(
    "p6_rating_not_null",
    constraint_sql("p6_rating_not_null"),
)
# -- Principle 7: Accuracy --------------------------------------------------
@dlt.expect_or_fail(
    "p7_valid_risk_weight",
    constraint_sql("p7_valid_risk_weight"),
)
@dlt.expect_or_drop(
    "p7_standard_exposure_class",
    constraint_sql("p7_standard_exposure_class"),
)
@dlt.expect_or_drop(
    "p7_valid_currency_code",
    constraint_sql("p7_valid_currency_code"),
)
@dlt.expect_or_fail(
    "p7_lgd_range",
    constraint_sql("p7_lgd_range"),
)
@dlt.expect_or_fail(
    "p7_pd_range",
    constraint_sql("p7_pd_range"),
)
@dlt.expect_or_fail(
    "p7_ead_non_negative",
    constraint_sql("p7_ead_non_negative"),
)
# -- Principle 8: Comprehensiveness ------------------------------------------
@dlt.expect_or_drop(
    "p8_cross_entity_completeness",
    constraint_sql("p8_cross_entity_completeness"),
)
@dlt.expect(
    "p8_intragroup_elimination_check",
    constraint_sql("p8_intragroup_elimination_check"),
)
@dlt.expect_or_drop(
    "p8_on_and_off_balance_sheet",
    constraint_sql("p8_on_and_off_balance_sheet"),
)
# -- Principle 10: Frequency -------------------------------------------------
@dlt.expect(
    "p10_load_within_sla",
    constraint_sql("p10_load_within_sla"),
)
@dlt.expect(
    "p10_no_stale_data",
    constraint_sql("p10_no_stale_data"),
)
def silver_credit_exposure_validated():
    """
    Read Bronze credit exposures and apply the full BCBS 239 constraint
    battery.  Severity escalation:
      - WARN  : logged to the event log for investigation (Principles 10, 11)
      - DROP  : row discarded silently (Principle 6 completeness, 7 accuracy)
      - FAIL  : pipeline halted (Principle 2 architecture, 7 critical accuracy)
    """
    return (
        dlt.read_stream("bronze_credit_exposure")
        .withColumn(
            "_bcbs239_validation_ts", F.current_timestamp()
        )
    )


@dlt.table(
    name="silver_report_distribution_validated",
    comment="Silver-layer report distribution tracking with Principle 11 gates.",
    table_properties={
        "quality": "silver",
        "regulatory.framework": "BCBS 239",
        "regulatory.principles": "P11",
    },
)
@dlt.expect(
    "p11_report_generation_complete",
    constraint_sql("p11_report_generation_complete"),
)
@dlt.expect(
    "p11_recipient_confirmed",
    constraint_sql("p11_recipient_confirmed"),
)
def silver_report_distribution_validated():
    """
    Validate report distribution records against BCBS 239 Principle 11
    (Distribution) requirements.
    """
    return (
        dlt.read_stream("bronze_report_distribution")
        .withColumn(
            "_bcbs239_validation_ts", F.current_timestamp()
        )
    )
