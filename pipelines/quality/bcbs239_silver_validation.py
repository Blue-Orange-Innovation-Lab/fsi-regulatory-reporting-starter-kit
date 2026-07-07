# Databricks notebook source
# MAGIC %md
# MAGIC # BCBS 239 Silver Layer Validation Pipeline
# MAGIC
# MAGIC Delta Live Tables pipeline that reads Bronze credit exposure data and
# MAGIC applies the BCBS 239 data quality constraint library.
# MAGIC
# MAGIC ## Severity escalation strategy
# MAGIC
# MAGIC | Layer  | Severity | DLT Action          | Rationale                                  |
# MAGIC |--------|----------|---------------------|--------------------------------------------|
# MAGIC | Bronze | WARN     | `@dlt.expect`       | Capture all data, log quality issues       |
# MAGIC | Silver | DROP     | `@dlt.expect_or_drop` | Remove incomplete/invalid rows           |
# MAGIC | Gold   | FAIL     | `@dlt.expect_or_fail` | Halt pipeline on any remaining defect    |
# MAGIC
# MAGIC ## BCBS 239 Principles covered
# MAGIC
# MAGIC - **Principle 2** -- Data Architecture & IT Infrastructure
# MAGIC - **Principle 6** -- Completeness
# MAGIC - **Principle 7** -- Accuracy
# MAGIC - **Principle 8** -- Comprehensiveness
# MAGIC - **Principle 10** -- Frequency & Timeliness
# MAGIC - **Principle 11** -- Distribution

# COMMAND ----------

import dlt
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
    TimestampType,
    DateType,
    BooleanType,
)

# Import the BCBS 239 constraint library
# In Databricks, ensure the data_quality package is on the Python path
# (e.g. via Repos or a wheel installed on the cluster).
from data_quality.bcbs239_constraints import constraint_sql, CONSTRAINTS
from data_quality.reconciliation import (
    validate_against_source_control_total,
    validate_temporal_consistency,
)

# COMMAND ----------
# MAGIC %md
# MAGIC ## 1. Bronze source: streaming ingest of credit exposures
# MAGIC
# MAGIC This table is expected to already exist in the pipeline, populated by
# MAGIC the ingestion layer. We reference it via `dlt.read_stream`.

# COMMAND ----------

# ---------------------------------------------------------------------------
# 2. Silver Layer -- WARN constraints (observe & log, keep all rows)
# ---------------------------------------------------------------------------
# First pass: apply soft constraints that log violations to the DLT event
# log without discarding data. This enables quality dashboards while
# preserving data for investigation.
# ---------------------------------------------------------------------------

@dlt.table(
    name="silver_credit_exposure_warned",
    comment=(
        "Silver layer pass 1: all Bronze credit exposure rows with BCBS 239 "
        "WARN-level constraints applied. Violations are logged to the DLT "
        "event log but rows are retained for investigation."
    ),
    table_properties={
        "quality": "silver",
        "regulatory.framework": "BCBS 239",
        "regulatory.principles": "P2,P6,P7,P8,P10",
        "regulatory.layer": "warn",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true",
    },
)
# -- Principle 2: Data Architecture (warn first, fail at Gold) ---------------
@dlt.expect(
    "p2_entity_hierarchy_complete",
    constraint_sql("p2_entity_hierarchy_complete"),
)
@dlt.expect(
    "p2_entity_level_valid",
    constraint_sql("p2_entity_level_valid"),
)
# -- Principle 6: Completeness (warn before dropping) ------------------------
@dlt.expect(
    "p6_no_null_counterparty",
    constraint_sql("p6_no_null_counterparty"),
)
@dlt.expect(
    "p6_no_null_exposure_amount",
    constraint_sql("p6_no_null_exposure_amount"),
)
@dlt.expect(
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
# -- Principle 7: Accuracy (warn before dropping/failing) --------------------
@dlt.expect(
    "p7_valid_risk_weight",
    constraint_sql("p7_valid_risk_weight"),
)
@dlt.expect(
    "p7_standard_exposure_class",
    constraint_sql("p7_standard_exposure_class"),
)
@dlt.expect(
    "p7_valid_currency_code",
    constraint_sql("p7_valid_currency_code"),
)
@dlt.expect(
    "p7_lgd_range",
    constraint_sql("p7_lgd_range"),
)
@dlt.expect(
    "p7_pd_range",
    constraint_sql("p7_pd_range"),
)
@dlt.expect(
    "p7_ead_non_negative",
    constraint_sql("p7_ead_non_negative"),
)
# -- Principle 8: Comprehensiveness ------------------------------------------
@dlt.expect(
    "p8_cross_entity_completeness",
    constraint_sql("p8_cross_entity_completeness"),
)
@dlt.expect(
    "p8_intragroup_elimination_check",
    constraint_sql("p8_intragroup_elimination_check"),
)
@dlt.expect(
    "p8_on_and_off_balance_sheet",
    constraint_sql("p8_on_and_off_balance_sheet"),
)
# -- Principle 10: Frequency & Timeliness ------------------------------------
@dlt.expect(
    "p10_load_within_sla",
    constraint_sql("p10_load_within_sla"),
)
@dlt.expect(
    "p10_no_stale_data",
    constraint_sql("p10_no_stale_data"),
)
def silver_credit_exposure_warned():
    """
    Pass 1 -- WARN layer. Stream from Bronze, apply all constraints as
    expectations (warn-only). Every row passes through; violations appear
    in the DLT event log for monitoring dashboards.
    """
    return (
        dlt.read_stream("bronze_credit_exposure")
        .withColumn("_dq_warn_timestamp", F.current_timestamp())
        .withColumn("_dq_layer", F.lit("silver_warn"))
    )


# ---------------------------------------------------------------------------
# 3. Silver Layer -- DROP constraints (remove bad rows)
# ---------------------------------------------------------------------------
# Second pass: discard rows that fail completeness and accuracy checks.
# This produces the curated Silver dataset used for downstream aggregation.
# ---------------------------------------------------------------------------

@dlt.table(
    name="silver_credit_exposure_clean",
    comment=(
        "Silver layer pass 2: credit exposures with incomplete or invalid "
        "rows dropped. This is the curated dataset for downstream Gold "
        "aggregation and regulatory reporting."
    ),
    table_properties={
        "quality": "silver",
        "regulatory.framework": "BCBS 239",
        "regulatory.principles": "P6,P7,P8",
        "regulatory.layer": "drop",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true",
    },
)
# -- Principle 6: Completeness (DROP rows missing required fields) -----------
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
# -- Principle 7: Accuracy (DROP rows with invalid codes/classes) ------------
@dlt.expect_or_drop(
    "p7_standard_exposure_class",
    constraint_sql("p7_standard_exposure_class"),
)
@dlt.expect_or_drop(
    "p7_valid_currency_code",
    constraint_sql("p7_valid_currency_code"),
)
# -- Principle 8: Comprehensiveness (DROP incomplete dimension rows) ---------
@dlt.expect_or_drop(
    "p8_cross_entity_completeness",
    constraint_sql("p8_cross_entity_completeness"),
)
@dlt.expect_or_drop(
    "p8_on_and_off_balance_sheet",
    constraint_sql("p8_on_and_off_balance_sheet"),
)
def silver_credit_exposure_clean():
    """
    Pass 2 -- DROP layer. Read from the warn-layer table and discard rows
    that violate completeness, accuracy, or comprehensiveness constraints.
    The surviving rows form the clean Silver dataset.
    """
    return (
        dlt.read_stream("silver_credit_exposure_warned")
        .withColumn("_dq_drop_timestamp", F.current_timestamp())
        .withColumn("_dq_layer", F.lit("silver_drop"))
    )


# ---------------------------------------------------------------------------
# 4. Silver Layer -- FAIL constraints (halt on critical violations)
# ---------------------------------------------------------------------------
# Final Silver gate: if any row still violates critical data architecture
# or accuracy constraints, the pipeline is halted. This ensures that only
# structurally and numerically valid data reaches the Gold layer.
# ---------------------------------------------------------------------------

@dlt.table(
    name="silver_credit_exposure_validated",
    comment=(
        "Silver layer pass 3: final validation gate. Pipeline FAILS if any "
        "row violates critical BCBS 239 Principle 2 (architecture) or "
        "Principle 7 (accuracy) constraints. Output is Gold-ready."
    ),
    table_properties={
        "quality": "silver",
        "regulatory.framework": "BCBS 239",
        "regulatory.principles": "P2,P7",
        "regulatory.layer": "fail",
        "regulatory.gold_ready": "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true",
    },
)
# -- Principle 2: Data Architecture (FAIL -- structural integrity) -----------
@dlt.expect_or_fail(
    "p2_entity_hierarchy_complete",
    constraint_sql("p2_entity_hierarchy_complete"),
)
@dlt.expect_or_fail(
    "p2_entity_level_valid",
    constraint_sql("p2_entity_level_valid"),
)
@dlt.expect_or_fail(
    "p2_schema_consistency_exposure_id",
    constraint_sql("p2_schema_consistency_exposure_id"),
)
@dlt.expect_or_fail(
    "p2_schema_consistency_reporting_date",
    constraint_sql("p2_schema_consistency_reporting_date"),
)
# -- Principle 7: Accuracy (FAIL -- numerical integrity) ---------------------
@dlt.expect_or_fail(
    "p7_valid_risk_weight",
    constraint_sql("p7_valid_risk_weight"),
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
def silver_credit_exposure_validated():
    """
    Pass 3 -- FAIL gate. Read from the clean Silver table and apply
    critical constraints as hard failures. Any violation halts the
    pipeline, preventing corrupt data from reaching Gold.

    After this gate, the data is certified for:
      - Regulatory capital calculations (RWA, capital ratios)
      - Large exposure aggregation
      - Stress testing input
      - COREP/FINREP reporting
    """
    return (
        dlt.read_stream("silver_credit_exposure_clean")
        .withColumn("_dq_fail_timestamp", F.current_timestamp())
        .withColumn("_dq_layer", F.lit("silver_fail"))
        .withColumn("_bcbs239_certified", F.lit(True))
    )


# ---------------------------------------------------------------------------
# 5. Reconciliation views (batch, not streaming)
# ---------------------------------------------------------------------------
# These tables run reconciliation checks at the end of each pipeline
# update and publish results both as DLT tables and to the audit log.
# ---------------------------------------------------------------------------

@dlt.table(
    name="silver_reconciliation_results",
    comment=(
        "Reconciliation check results for BCBS 239 Principle 7 (Accuracy). "
        "Contains control total comparisons and temporal consistency checks "
        "executed at pipeline completion."
    ),
    table_properties={
        "quality": "silver",
        "regulatory.framework": "BCBS 239",
        "regulatory.principles": "P7,P8,P10",
        "regulatory.audit_relevant": "true",
    },
)
def silver_reconciliation_results():
    """
    Execute reconciliation checks and publish results as a DLT table.

    This is a batch (non-streaming) table that runs once per pipeline
    update. It reads the validated Silver credit exposures and compares
    them against source control totals and prior-period values.
    """
    spark = SparkSession.builder.getOrCreate()

    validated_df = dlt.read("silver_credit_exposure_validated")
    reporting_date = (
        validated_df
        .select(F.max("reporting_date").alias("max_date"))
        .collect()[0]["max_date"]
    )
    reporting_date_str = str(reporting_date)

    # --- Control total reconciliation (Principle 7) -------------------------
    # In production, source_control_totals would come from a reference table
    # populated by the upstream source system feed.
    source_totals_df = spark.table("regulatory.reference.source_control_totals")
    source_row = (
        source_totals_df
        .filter(F.col("reporting_date") == reporting_date_str)
        .filter(F.col("measure") == "total_exposure_amount")
        .select("control_total")
        .collect()
    )

    results = []

    if source_row:
        source_total = float(source_row[0]["control_total"])
        ctrl_result = validate_against_source_control_total(
            spark=spark,
            pipeline_df=validated_df,
            source_control_total=source_total,
            reporting_date=reporting_date_str,
            entity_id="GROUP",
            amount_column="exposure_amount",
            tolerance=0.001,
        )
        results.append(ctrl_result)

    # --- Temporal consistency (Principle 7 + 10) ----------------------------
    # Compare current period total against prior business day
    prior_date = (
        spark.table("regulatory.reference.business_calendar")
        .filter(F.col("calendar_date") < reporting_date_str)
        .filter(F.col("is_business_day") == True)
        .orderBy(F.col("calendar_date").desc())
        .select("calendar_date")
        .limit(1)
        .collect()
    )

    if prior_date:
        prior_date_str = str(prior_date[0]["calendar_date"])
        prior_df = (
            spark.table("regulatory.silver.credit_exposure_validated")
            .filter(F.col("reporting_date") == prior_date_str)
        )
        temp_result = validate_temporal_consistency(
            spark=spark,
            current_df=validated_df,
            prior_df=prior_df,
            reporting_date=reporting_date_str,
            prior_reporting_date=prior_date_str,
            entity_id="GROUP",
            amount_column="exposure_amount",
            threshold=0.20,
        )
        results.append(temp_result)

    # Build results DataFrame
    if results:
        return spark.createDataFrame(results)
    else:
        # Return empty DataFrame with correct schema if no checks ran
        from data_quality.reconciliation import _RECONCILIATION_LOG_SCHEMA
        return spark.createDataFrame([], schema=_RECONCILIATION_LOG_SCHEMA)
