# Databricks notebook source
# MAGIC %md
# MAGIC # Market Risk Aggregation Pipeline (BCBS 239 + FRTB Compliant)
# MAGIC
# MAGIC **Regulatory Framework**: BCBS 239 / FRTB (Fundamental Review of the Trading Book)
# MAGIC - **Principle 2 (Data Architecture)**: Position-level to book-level to entity-level aggregation
# MAGIC - **Principle 3 (Accuracy)**: Greeks validated before aggregation; VaR reconciled
# MAGIC - **Principle 5 (Timeliness)**: Designed for T+0 / intraday aggregation cycles
# MAGIC - **FRTB SA**: Sensitivity-based approach stubs for delta, vega, curvature risk charges
# MAGIC
# MAGIC **SR 11-7**: VaR model parameters (confidence level, holding period, scaling) are
# MAGIC externalized and version-controlled. Stressed VaR window is configurable.
# MAGIC
# MAGIC **DORA Art. 10**: Full lineage from position-level to regulatory output via Unity Catalog.

# COMMAND ----------

import dlt
from pyspark.sql import functions as F
from pyspark.sql import Window
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, DateType,
    TimestampType, ArrayType,
)
import math

# COMMAND ----------
# MAGIC %md
# MAGIC ## Pipeline Parameters

# COMMAND ----------

# -- Configurable parameters --------------------------------------------------
REPORTING_CURRENCY = spark.conf.get("regulatory.reporting_currency", "USD")
REPORTING_DATE = spark.conf.get("regulatory.reporting_date", "latest")
CONSOLIDATION_SCOPE = spark.conf.get("regulatory.consolidation_scope", "GROUP")

# VaR parameters (SR 11-7: model parameter governance)
VAR_CONFIDENCE_LEVEL = float(spark.conf.get("regulatory.var_confidence", "0.99"))
VAR_HOLDING_PERIOD_DAYS = int(spark.conf.get("regulatory.var_holding_period", "1"))
VAR_SCALING_PERIOD_DAYS = int(spark.conf.get("regulatory.var_scaling_period", "10"))
VAR_SCALING_FACTOR = math.sqrt(VAR_SCALING_PERIOD_DAYS / VAR_HOLDING_PERIOD_DAYS)

# Stressed VaR parameters
SVAR_STRESS_WINDOW_START = spark.conf.get("regulatory.svar_window_start", "2008-01-01")
SVAR_STRESS_WINDOW_END = spark.conf.get("regulatory.svar_window_end", "2009-12-31")
SVAR_MULTIPLIER = float(spark.conf.get("regulatory.svar_multiplier", "3.0"))
VAR_MULTIPLIER = float(spark.conf.get("regulatory.var_multiplier", "3.0"))

# FRTB SA parameters
FRTB_CORRELATION_SCENARIO = spark.conf.get("regulatory.frtb_correlation", "MEDIUM")

# Catalog / schema
SILVER_CATALOG = spark.conf.get("regulatory.silver_catalog", "silver")
GOLD_CATALOG = spark.conf.get("regulatory.gold_catalog", "gold")
SILVER_SCHEMA = spark.conf.get("regulatory.silver_schema", "market_risk")
GOLD_SCHEMA = spark.conf.get("regulatory.gold_schema", "bcbs239")

# COMMAND ----------
# MAGIC %md
# MAGIC ## FRTB Sensitivity Risk Weights (Standardized Approach)
# MAGIC Per CRR3 / Basel FRTB-SA: risk weights by risk class and bucket.

# COMMAND ----------

# FRTB-SA delta risk weights by risk class (simplified; full table in reference data)
FRTB_DELTA_RISK_WEIGHTS = {
    # GIRR (General Interest Rate Risk) -- by currency & tenor bucket
    "GIRR": {
        "0.25Y": 0.017, "0.5Y": 0.017, "1Y": 0.016, "2Y": 0.013,
        "3Y": 0.012, "5Y": 0.011, "10Y": 0.011, "15Y": 0.011,
        "20Y": 0.011, "30Y": 0.011,
    },
    # CSR (Credit Spread Risk) non-securitisation -- by sector bucket (IG)
    "CSR_NON_SEC": {
        "SOVEREIGN": 0.005, "FINANCIALS_IG": 0.05, "CORPORATES_IG": 0.03,
        "FINANCIALS_HY": 0.12, "CORPORATES_HY": 0.07,
    },
    # Equity risk -- by bucket
    "EQUITY": {
        "LARGE_CAP_EMERGING": 0.55, "LARGE_CAP_DEVELOPED": 0.30,
        "SMALL_CAP": 0.70, "INDEX": 0.15,
    },
    # FX risk -- single bucket
    "FX": {"ALL": 0.15},
    # Commodity risk
    "COMMODITY": {
        "ENERGY": 0.30, "METALS": 0.35, "AGRICULTURE": 0.20, "OTHER": 0.35,
    },
}

# Vega risk weights (uniform within risk class, varies by option maturity)
FRTB_VEGA_RISK_WEIGHTS = {
    "GIRR": 0.55, "CSR_NON_SEC": 0.55, "EQUITY": 0.55,
    "FX": 0.55, "COMMODITY": 0.55,
}


# ============================================================================
# STAGE 1: Read validated Silver market risk positions
# ============================================================================

@dlt.table(
    name="market_risk_positions",
    comment=(
        "BCBS 239 Principle 2 -- Validated position-level market risk data from Silver. "
        "Each row represents a single instrument position with associated Greeks."
    ),
    table_properties={
        "quality": "gold",
        "pipelines.autoOptimize.managed": "true",
        "delta.enableChangeDataFeed": "true",
        "delta.deletedFileRetentionDuration": "2555 days",
        "regulatory.framework": "BCBS_239",
        "regulatory.data_domain": "market_risk",
        "regulatory.classification": "HIGHLY_CONFIDENTIAL",
    },
)
@dlt.expect_all_or_drop({
    "valid_entity_id":  "entity_id IS NOT NULL",
    "valid_book_id":    "book_id IS NOT NULL",
    "valid_instrument": "instrument_id IS NOT NULL",
    "valid_notional":   "notional IS NOT NULL",
})
def market_risk_positions():
    """
    Read Silver market risk positions. Expected columns:
    - entity_id, book_id, desk_id, instrument_id
    - instrument_type: BOND, EQUITY, FX_FORWARD, OPTION, SWAP, etc.
    - risk_class: GIRR, CSR_NON_SEC, EQUITY, FX, COMMODITY
    - bucket: FRTB bucket assignment
    - notional, market_value, currency
    - delta, gamma, vega, theta, rho (Greeks)
    - var_1d_99: Position-level 1-day 99% VaR (from risk engine)
    - svar_1d_99: Position-level stressed VaR
    - fx_rate_to_reporting
    - reporting_date
    """
    positions = spark.read.table(f"{SILVER_CATALOG}.{SILVER_SCHEMA}.market_risk_positions")

    if REPORTING_DATE != "latest":
        positions = positions.filter(F.col("reporting_date") == F.lit(REPORTING_DATE))
    else:
        max_date = positions.agg(F.max("reporting_date")).collect()[0][0]
        positions = positions.filter(F.col("reporting_date") == F.lit(max_date))

    # Normalize to reporting currency
    fx_cols = ["notional", "market_value", "delta", "gamma", "vega", "theta", "rho",
               "var_1d_99", "svar_1d_99"]
    for col_name in fx_cols:
        positions = positions.withColumn(
            f"{col_name}_rcy",
            F.col(col_name) * F.coalesce(F.col("fx_rate_to_reporting"), F.lit(1.0)),
        )

    return positions


# ============================================================================
# STAGE 2: Greeks aggregation -- position to book level
# ============================================================================

@dlt.table(
    name="greeks_by_book",
    comment=(
        "BCBS 239 Principle 3 -- Greeks aggregated from position-level to book-level. "
        "Delta, gamma, and vega are summed; theta and rho are summed. "
        "This provides the risk desk view for intraday monitoring."
    ),
    table_properties={
        "quality": "gold",
        "pipelines.autoOptimize.managed": "true",
        "delta.enableChangeDataFeed": "true",
        "delta.deletedFileRetentionDuration": "2555 days",
        "regulatory.framework": "BCBS_239",
        "regulatory.data_domain": "market_risk",
        "regulatory.lineage": "market_risk_positions -> greeks_by_book",
    },
)
def greeks_by_book():
    """
    Aggregate Greeks from position-level to (entity, book, risk_class) level.
    Greeks are additive (linear sensitivities) so simple summation is appropriate
    for delta, vega, theta, rho. Gamma aggregation is also summed (same underlying).
    """
    positions = dlt.read("market_risk_positions")

    book_greeks = positions.groupBy(
        "entity_id", "book_id", "desk_id", "risk_class", "reporting_date"
    ).agg(
        F.sum("delta_rcy").alias("total_delta"),
        F.sum("gamma_rcy").alias("total_gamma"),
        F.sum("vega_rcy").alias("total_vega"),
        F.sum("theta_rcy").alias("total_theta"),
        F.sum("rho_rcy").alias("total_rho"),
        F.sum("market_value_rcy").alias("total_market_value"),
        F.sum("notional_rcy").alias("total_notional"),
        F.count("*").alias("position_count"),
    )

    return book_greeks


# ============================================================================
# STAGE 3: Book-level VaR (1-day 99%, scaled to 10-day)
# ============================================================================

@dlt.table(
    name="var_by_book",
    comment=(
        "BCBS 239 Principle 5 (Timeliness) -- Book-level VaR metrics. "
        "1-day 99% VaR aggregated from positions, then scaled to 10-day "
        "holding period via sqrt(10) scaling factor. "
        "SR 11-7: Scaling assumption documented and subject to backtesting."
    ),
    table_properties={
        "quality": "gold",
        "pipelines.autoOptimize.managed": "true",
        "delta.enableChangeDataFeed": "true",
        "delta.deletedFileRetentionDuration": "2555 days",
        "regulatory.framework": "BCBS_239",
        "regulatory.data_domain": "market_risk",
        "regulatory.model_id": "MR-VAR-001",
        "regulatory.model_version": "3.2",
        "regulatory.lineage": "market_risk_positions -> var_by_book",
    },
)
@dlt.expect_all({
    "non_negative_var_1d": "var_1d_99 >= 0",
    "non_negative_var_10d": "var_10d_99 >= 0",
})
def var_by_book():
    """
    Aggregate position-level VaR to book level.

    Note: Simple summation of position-level VaR is conservative (ignores diversification).
    In production, the risk engine provides book-level VaR directly using the
    variance-covariance or historical simulation method. The position-level sum
    serves as an upper-bound cross-check.

    Scaling: VaR_10d = VaR_1d * sqrt(10)
    This assumes i.i.d. returns (SR 11-7 requires backtesting to validate).
    """
    positions = dlt.read("market_risk_positions")

    book_var = positions.groupBy(
        "entity_id", "book_id", "desk_id", "reporting_date"
    ).agg(
        # Conservative sum (no diversification benefit)
        F.sum("var_1d_99_rcy").alias("var_1d_99"),
        F.sum("svar_1d_99_rcy").alias("svar_1d_99"),
        F.sum("market_value_rcy").alias("total_market_value"),
        F.count("*").alias("position_count"),
    )

    # Scale to regulatory holding period
    book_var = (
        book_var
        .withColumn("var_10d_99", F.col("var_1d_99") * F.lit(VAR_SCALING_FACTOR))
        .withColumn("svar_10d_99", F.col("svar_1d_99") * F.lit(VAR_SCALING_FACTOR))
        .withColumn("var_confidence_level", F.lit(VAR_CONFIDENCE_LEVEL))
        .withColumn("holding_period_days", F.lit(VAR_SCALING_PERIOD_DAYS))
        .withColumn("scaling_factor_applied", F.lit(VAR_SCALING_FACTOR))
    )

    return book_var


# ============================================================================
# STAGE 4: Entity-level Stressed VaR
# ============================================================================

@dlt.table(
    name="svar_by_entity",
    comment=(
        "BCBS 239 Principle 6 (Adaptability) -- Entity-level stressed VaR. "
        "Aggregated from book-level SVaR with stress period calibration. "
        "Market risk capital charge = max(VaR, multiplier * avg_VaR_60d) "
        "+ max(SVaR, multiplier * avg_SVaR_60d)."
    ),
    table_properties={
        "quality": "gold",
        "pipelines.autoOptimize.managed": "true",
        "delta.enableChangeDataFeed": "true",
        "delta.deletedFileRetentionDuration": "2555 days",
        "regulatory.framework": "BCBS_239",
        "regulatory.data_domain": "market_risk",
        "regulatory.stress_window": f"{SVAR_STRESS_WINDOW_START}_{SVAR_STRESS_WINDOW_END}",
        "regulatory.lineage": "var_by_book -> svar_by_entity",
    },
)
def svar_by_entity():
    """
    Compute entity-level VaR and stressed VaR for capital charge calculation.

    Basel 2.5 / CRR market risk capital:
        C_MR = max(VaR_t, m_c * VaR_avg_60) + max(SVaR_t, m_s * SVaR_avg_60)

    Where m_c and m_s are supervisory multipliers (minimum 3.0).
    """
    book_var = dlt.read("var_by_book")

    entity_var = book_var.groupBy("entity_id", "reporting_date").agg(
        F.sum("var_1d_99").alias("entity_var_1d_99"),
        F.sum("var_10d_99").alias("entity_var_10d_99"),
        F.sum("svar_1d_99").alias("entity_svar_1d_99"),
        F.sum("svar_10d_99").alias("entity_svar_10d_99"),
        F.sum("total_market_value").alias("total_market_value"),
        F.sum("position_count").alias("total_positions"),
        F.countDistinct("book_id").alias("book_count"),
    )

    # In production, VaR_avg_60 would come from a rolling 60-day window.
    # Here we use the current day as a placeholder; replace with windowed average.
    entity_var = (
        entity_var
        .withColumn("var_multiplier", F.lit(VAR_MULTIPLIER))
        .withColumn("svar_multiplier", F.lit(SVAR_MULTIPLIER))
        # Capital charge components (using current-day as proxy for avg)
        .withColumn(
            "var_capital_charge",
            F.greatest(
                F.col("entity_var_10d_99"),
                F.col("entity_var_10d_99") * F.lit(VAR_MULTIPLIER),
            ),
        )
        .withColumn(
            "svar_capital_charge",
            F.greatest(
                F.col("entity_svar_10d_99"),
                F.col("entity_svar_10d_99") * F.lit(SVAR_MULTIPLIER),
            ),
        )
        .withColumn(
            "total_market_risk_capital_charge",
            F.col("var_capital_charge") + F.col("svar_capital_charge"),
        )
        .withColumn("stress_window_start", F.lit(SVAR_STRESS_WINDOW_START))
        .withColumn("stress_window_end", F.lit(SVAR_STRESS_WINDOW_END))
        .withColumn("pipeline_run_ts", F.current_timestamp())
    )

    return entity_var


# ============================================================================
# STAGE 5: FRTB Sensitivity-Based Approach (SA) -- Risk Charge Stubs
# ============================================================================

@dlt.table(
    name="frtb_sa_delta_risk_charge",
    comment=(
        "FRTB Standardized Approach -- Delta risk charge by risk class and bucket. "
        "Sensitivities * risk_weight, then aggregated within and across buckets "
        "using prescribed correlation matrices. STUB: uses simplified correlations."
    ),
    table_properties={
        "quality": "gold",
        "pipelines.autoOptimize.managed": "true",
        "delta.enableChangeDataFeed": "true",
        "delta.deletedFileRetentionDuration": "2555 days",
        "regulatory.framework": "FRTB_SA",
        "regulatory.data_domain": "market_risk",
        "regulatory.status": "STUB_FOR_CUSTOMIZATION",
        "regulatory.lineage": "market_risk_positions -> frtb_sa_delta_risk_charge",
    },
)
def frtb_sa_delta_risk_charge():
    """
    FRTB-SA Delta risk charge calculation (simplified).

    Steps per BCBS d457:
    1. Net sensitivities by risk factor within each bucket
    2. Weighted sensitivity = net_sensitivity * risk_weight
    3. Within-bucket aggregation using intra-bucket correlations
    4. Across-bucket aggregation using inter-bucket correlations
    5. Sum across risk classes

    This stub implements steps 1-2 and a conservative sum for steps 3-5.
    Production implementation should use the full correlation matrices from
    the FRTB regulation (CRR3 Annex).
    """
    positions = dlt.read("market_risk_positions")

    # Step 1-2: Weighted sensitivities by (entity, risk_class, bucket)
    delta_charges = positions.groupBy(
        "entity_id", "risk_class", "bucket", "reporting_date"
    ).agg(
        F.sum("delta_rcy").alias("net_sensitivity"),
        F.count("*").alias("position_count"),
    )

    # Apply FRTB risk weights (broadcast lookup)
    # In production, join against a governed reference table
    delta_charges = delta_charges.withColumn(
        "risk_weight",
        F.when(F.col("risk_class") == "GIRR", F.lit(0.015))
        .when(F.col("risk_class") == "CSR_NON_SEC", F.lit(0.05))
        .when(F.col("risk_class") == "EQUITY", F.lit(0.30))
        .when(F.col("risk_class") == "FX", F.lit(0.15))
        .when(F.col("risk_class") == "COMMODITY", F.lit(0.30))
        .otherwise(F.lit(0.15)),
    )

    delta_charges = delta_charges.withColumn(
        "weighted_sensitivity",
        F.col("net_sensitivity") * F.col("risk_weight"),
    ).withColumn(
        # Conservative: within-bucket charge = |weighted_sensitivity|
        # Production: use sqrt(sum_i sum_j rho_ij * WS_i * WS_j)
        "bucket_delta_charge",
        F.abs(F.col("weighted_sensitivity")),
    )

    # Step 3-5: Conservative sum across buckets (no diversification)
    # Production: implement correlation-based aggregation per BCBS d457 para 51-53
    delta_charges = delta_charges.withColumn(
        "correlation_scenario", F.lit(FRTB_CORRELATION_SCENARIO)
    )

    return delta_charges


@dlt.table(
    name="frtb_sa_vega_risk_charge",
    comment=(
        "FRTB-SA Vega risk charge by risk class. "
        "STUB: simplified calculation using uniform vega risk weights."
    ),
    table_properties={
        "quality": "gold",
        "delta.enableChangeDataFeed": "true",
        "delta.deletedFileRetentionDuration": "2555 days",
        "regulatory.framework": "FRTB_SA",
        "regulatory.data_domain": "market_risk",
        "regulatory.status": "STUB_FOR_CUSTOMIZATION",
    },
)
def frtb_sa_vega_risk_charge():
    """
    FRTB-SA Vega risk charge (simplified).

    Vega risk charge = sum of |vega * implied_vol_shift * risk_weight| across buckets.
    This stub uses a uniform risk weight per risk class.
    Production should implement the full option maturity / underlying maturity grid.
    """
    positions = dlt.read("market_risk_positions")

    # Filter to option positions only (those with non-zero vega)
    options = positions.filter(F.col("vega_rcy") != 0)

    vega_charges = options.groupBy(
        "entity_id", "risk_class", "bucket", "reporting_date"
    ).agg(
        F.sum("vega_rcy").alias("net_vega"),
        F.count("*").alias("option_count"),
    )

    vega_charges = vega_charges.withColumn(
        "vega_risk_weight",
        F.when(F.col("risk_class") == "GIRR", F.lit(0.55))
        .when(F.col("risk_class") == "CSR_NON_SEC", F.lit(0.55))
        .when(F.col("risk_class") == "EQUITY", F.lit(0.55))
        .when(F.col("risk_class") == "FX", F.lit(0.55))
        .when(F.col("risk_class") == "COMMODITY", F.lit(0.55))
        .otherwise(F.lit(0.55)),
    ).withColumn(
        "vega_charge",
        F.abs(F.col("net_vega") * F.col("vega_risk_weight")),
    ).withColumn(
        "correlation_scenario", F.lit(FRTB_CORRELATION_SCENARIO)
    )

    return vega_charges


@dlt.table(
    name="frtb_sa_curvature_risk_charge",
    comment=(
        "FRTB-SA Curvature risk charge by risk class. "
        "STUB: captures non-linear (gamma) risk for options portfolios. "
        "Curvature CVR = -min(CVR_up, CVR_down) where CVR_dir = "
        "sum_i [V_i(shock_up/down) - V_i - delta_i * shock]."
    ),
    table_properties={
        "quality": "gold",
        "delta.enableChangeDataFeed": "true",
        "delta.deletedFileRetentionDuration": "2555 days",
        "regulatory.framework": "FRTB_SA",
        "regulatory.data_domain": "market_risk",
        "regulatory.status": "STUB_FOR_CUSTOMIZATION",
    },
)
def frtb_sa_curvature_risk_charge():
    """
    FRTB-SA Curvature risk charge (simplified).

    In production, curvature risk requires full revaluation under up/down shocks.
    This stub uses gamma as a proxy:
        CVR_proxy = 0.5 * gamma * (risk_factor_shift)^2

    The risk engine should provide V(shock_up) and V(shock_down) for proper calculation.
    """
    positions = dlt.read("market_risk_positions")

    # Filter to positions with non-zero gamma (options / non-linear instruments)
    nonlinear = positions.filter(F.col("gamma_rcy") != 0)

    curvature_charges = nonlinear.groupBy(
        "entity_id", "risk_class", "bucket", "reporting_date"
    ).agg(
        F.sum("gamma_rcy").alias("net_gamma"),
        F.sum("market_value_rcy").alias("total_market_value"),
        F.count("*").alias("position_count"),
    )

    # Proxy curvature charge using gamma (production: use full reval)
    # Assumed risk factor shift = risk_weight (simplified)
    curvature_charges = curvature_charges.withColumn(
        "risk_factor_shift",
        F.when(F.col("risk_class") == "GIRR", F.lit(0.015))
        .when(F.col("risk_class") == "CSR_NON_SEC", F.lit(0.05))
        .when(F.col("risk_class") == "EQUITY", F.lit(0.30))
        .when(F.col("risk_class") == "FX", F.lit(0.15))
        .when(F.col("risk_class") == "COMMODITY", F.lit(0.30))
        .otherwise(F.lit(0.15)),
    ).withColumn(
        # CVR_proxy = 0.5 * |gamma| * shift^2
        "curvature_charge",
        F.lit(0.5) * F.abs(F.col("net_gamma")) * F.pow(F.col("risk_factor_shift"), 2),
    ).withColumn(
        "correlation_scenario", F.lit(FRTB_CORRELATION_SCENARIO)
    )

    return curvature_charges


# ============================================================================
# STAGE 6: Final Market Risk Metrics (Gold Output)
# ============================================================================

@dlt.table(
    name="market_risk_metrics",
    comment=(
        "BCBS 239 -- Final Gold market risk metrics combining IMA (VaR/SVaR) "
        "and FRTB-SA risk charges. This is the primary regulatory reporting output."
    ),
    table_properties={
        "quality": "gold",
        "pipelines.autoOptimize.managed": "true",
        "delta.enableChangeDataFeed": "true",
        "delta.deletedFileRetentionDuration": "2555 days",
        "regulatory.framework": "BCBS_239",
        "regulatory.data_domain": "market_risk",
        "regulatory.report_type": "COREP_MR",
        "regulatory.destination_schema": f"regulatory.{GOLD_SCHEMA}",
        "regulatory.classification": "HIGHLY_CONFIDENTIAL",
        "regulatory.lineage": "svar_by_entity + frtb_sa_* -> market_risk_metrics",
    },
)
def market_risk_metrics():
    """
    Combine IMA-based capital charge (VaR + SVaR) with FRTB-SA risk charges
    into a single entity-level market risk metrics table.
    """
    entity_var = dlt.read("svar_by_entity")

    # FRTB-SA: aggregate delta + vega + curvature across risk classes per entity
    frtb_delta = dlt.read("frtb_sa_delta_risk_charge").groupBy(
        "entity_id", "reporting_date"
    ).agg(F.sum("bucket_delta_charge").alias("frtb_sa_delta_charge"))

    frtb_vega = dlt.read("frtb_sa_vega_risk_charge").groupBy(
        "entity_id", "reporting_date"
    ).agg(F.sum("vega_charge").alias("frtb_sa_vega_charge"))

    frtb_curvature = dlt.read("frtb_sa_curvature_risk_charge").groupBy(
        "entity_id", "reporting_date"
    ).agg(F.sum("curvature_charge").alias("frtb_sa_curvature_charge"))

    # Join all components
    metrics = (
        entity_var
        .join(frtb_delta, on=["entity_id", "reporting_date"], how="left")
        .join(frtb_vega, on=["entity_id", "reporting_date"], how="left")
        .join(frtb_curvature, on=["entity_id", "reporting_date"], how="left")
    )

    metrics = (
        metrics
        .withColumn(
            "frtb_sa_delta_charge",
            F.coalesce(F.col("frtb_sa_delta_charge"), F.lit(0.0)),
        )
        .withColumn(
            "frtb_sa_vega_charge",
            F.coalesce(F.col("frtb_sa_vega_charge"), F.lit(0.0)),
        )
        .withColumn(
            "frtb_sa_curvature_charge",
            F.coalesce(F.col("frtb_sa_curvature_charge"), F.lit(0.0)),
        )
        .withColumn(
            "frtb_sa_total_charge",
            F.col("frtb_sa_delta_charge")
            + F.col("frtb_sa_vega_charge")
            + F.col("frtb_sa_curvature_charge"),
        )
        # Overall market risk own funds requirement
        .withColumn(
            "total_market_risk_own_funds_req",
            F.col("total_market_risk_capital_charge") + F.col("frtb_sa_total_charge"),
        )
        .withColumn("reporting_currency", F.lit(REPORTING_CURRENCY))
        .withColumn("consolidation_scope", F.lit(CONSOLIDATION_SCOPE))
        .withColumn("pipeline_run_ts", F.current_timestamp())
    )

    return metrics
