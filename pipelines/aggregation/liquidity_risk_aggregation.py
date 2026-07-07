# Databricks notebook source
# MAGIC %md
# MAGIC # Liquidity Risk Aggregation Pipeline (BCBS 239 + Basel III LCR/NSFR)
# MAGIC
# MAGIC **Regulatory Framework**: BCBS 239 / Basel III Liquidity Standards
# MAGIC - **Principle 2 (Data Architecture)**: Aggregation from Silver cash flow data to Gold LCR/NSFR
# MAGIC - **Principle 3 (Accuracy)**: HQLA haircuts and run-off rates applied per Basel III rules
# MAGIC - **Principle 4 (Completeness)**: All material cash flows, counterparty types, HQLA categories
# MAGIC - **Principle 5 (Timeliness)**: Daily LCR calculation; monthly NSFR
# MAGIC
# MAGIC **LCR**: Liquidity Coverage Ratio = HQLA / Total Net Cash Outflows (30-day stress)
# MAGIC - Minimum requirement: 100%
# MAGIC
# MAGIC **NSFR**: Net Stable Funding Ratio = Available Stable Funding / Required Stable Funding
# MAGIC - Minimum requirement: 100%
# MAGIC
# MAGIC **DORA Art. 10**: Full pipeline lineage; CDF enabled for audit trail.

# COMMAND ----------

import dlt
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, DateType,
)

# COMMAND ----------
# MAGIC %md
# MAGIC ## Pipeline Parameters

# COMMAND ----------

REPORTING_CURRENCY = spark.conf.get("regulatory.reporting_currency", "USD")
REPORTING_DATE = spark.conf.get("regulatory.reporting_date", "latest")
CONSOLIDATION_SCOPE = spark.conf.get("regulatory.consolidation_scope", "GROUP")
LCR_STRESS_HORIZON_DAYS = int(spark.conf.get("regulatory.lcr_stress_horizon", "30"))
LCR_MINIMUM_RATIO = float(spark.conf.get("regulatory.lcr_minimum", "1.0"))
NSFR_MINIMUM_RATIO = float(spark.conf.get("regulatory.nsfr_minimum", "1.0"))

SILVER_CATALOG = spark.conf.get("regulatory.silver_catalog", "silver")
GOLD_CATALOG = spark.conf.get("regulatory.gold_catalog", "gold")
SILVER_SCHEMA = spark.conf.get("regulatory.silver_schema", "liquidity_risk")
GOLD_SCHEMA = spark.conf.get("regulatory.gold_schema", "bcbs239")

# COMMAND ----------
# MAGIC %md
# MAGIC ## HQLA Haircuts (Basel III Art. 10-12)
# MAGIC Level 1: 0% haircut (cash, central bank reserves, sovereign bonds 0% RW)
# MAGIC Level 2A: 15% haircut (sovereign/PSE bonds 20% RW, covered bonds AA-)
# MAGIC Level 2B: 25-50% haircut (corporate bonds, RMBS, equities)

# COMMAND ----------

# HQLA category haircuts per Basel III LCR standard
HQLA_HAIRCUTS = {
    # Level 1 assets -- 0% haircut, no cap
    "L1_CASH":                      0.00,
    "L1_CENTRAL_BANK_RESERVES":     0.00,
    "L1_SOVEREIGN_0PCT_RW":         0.00,
    "L1_CENTRAL_BANK_SECURITIES":   0.00,
    # Level 2A assets -- 15% haircut, max 40% of total HQLA
    "L2A_SOVEREIGN_20PCT_RW":       0.15,
    "L2A_COVERED_BONDS_AA":         0.15,
    "L2A_CORPORATE_BONDS_AA":       0.15,
    "L2A_PSE_20PCT_RW":             0.15,
    # Level 2B assets -- 25-50% haircut, max 15% of total HQLA
    "L2B_CORPORATE_BONDS_A_BBB":    0.50,
    "L2B_RMBS_AA":                  0.25,
    "L2B_EQUITIES":                 0.50,
    "L2B_CLO_SENIOR":               0.50,
}

# HQLA composition caps
HQLA_L2_CAP = 0.40        # Level 2 assets capped at 40% of total HQLA
HQLA_L2B_CAP = 0.15       # Level 2B assets capped at 15% of total HQLA

# Cash outflow run-off rates by counterparty / product type (30-day stress)
OUTFLOW_RUNOFF_RATES = {
    # Retail deposits
    "RETAIL_STABLE":                0.05,   # Insured, established relationship
    "RETAIL_LESS_STABLE":           0.10,   # Non-insured or high-value
    "RETAIL_TERM_EARLY_WITHDRAWAL": 0.00,   # Term deposits (no early withdrawal)
    # Wholesale unsecured
    "WHOLESALE_OPERATIONAL":        0.25,   # Operational deposits (clearing, custody)
    "WHOLESALE_OPERATIONAL_NETWORK":0.05,   # Portion covered by deposit insurance
    "WHOLESALE_NON_OPERATIONAL":    0.40,   # Non-operational, non-financial corporate
    "WHOLESALE_NON_OP_FINANCIAL":   1.00,   # Non-operational, financial institution
    "WHOLESALE_UNSECURED_OTHER":    1.00,
    # Secured funding
    "SECURED_L1_COLLATERAL":        0.00,   # Secured by Level 1 HQLA
    "SECURED_L2A_COLLATERAL":       0.15,   # Secured by Level 2A HQLA
    "SECURED_L2B_COLLATERAL":       0.25,   # Secured by Level 2B
    "SECURED_OTHER_COLLATERAL":     1.00,   # Secured by non-HQLA
    # Committed facilities
    "COMMITTED_CREDIT_RETAIL":      0.05,   # Retail committed credit facilities
    "COMMITTED_CREDIT_CORPORATE":   0.10,   # Non-financial corporate
    "COMMITTED_CREDIT_FINANCIAL":   1.00,   # Financial institution
    "COMMITTED_LIQUIDITY_FINANCIAL":1.00,   # Liquidity facility to financial
    "COMMITTED_LIQUIDITY_OTHER":    0.30,   # Liquidity facility to non-financial
    # Derivatives
    "DERIVATIVES_MARGIN_CALLS":     1.00,   # Increased collateral needs
    "DERIVATIVES_MTNS":             1.00,   # Mark-to-market changes
    # Other
    "DEBT_MATURING_30D":            1.00,   # Own debt maturing within 30 days
    "OTHER_CONTRACTUAL":            1.00,
}

# Cash inflow rates (capped at 75% of outflows per Basel III)
INFLOW_RATES = {
    "MATURING_SECURED_L1":          0.00,   # Secured by L1 -- reinvested
    "MATURING_SECURED_L2A":         0.15,
    "MATURING_SECURED_OTHER":       1.00,
    "MATURING_UNSECURED_RETAIL":    0.50,
    "MATURING_UNSECURED_WHOLESALE": 1.00,
    "MATURING_UNSECURED_FINANCIAL": 1.00,
    "DERIVATIVES_RECEIVABLE":       1.00,
    "OTHER_CONTRACTUAL_INFLOW":     0.50,
}
INFLOW_CAP_RATIO = 0.75  # Inflows capped at 75% of gross outflows

# NSFR factors (Available Stable Funding / Required Stable Funding)
ASF_FACTORS = {
    "CAPITAL":                      1.00,
    "RETAIL_STABLE_GT1Y":           0.95,
    "RETAIL_LESS_STABLE_GT1Y":      0.90,
    "WHOLESALE_OPERATIONAL_GT1Y":   0.50,
    "WHOLESALE_NON_OP_GT1Y":        0.50,
    "WHOLESALE_NON_OP_6M_1Y":       0.50,
    "WHOLESALE_NON_OP_LT6M":        0.00,
    "OTHER_LIABILITIES_GT1Y":       1.00,
    "OTHER_LIABILITIES_LT1Y":       0.00,
}

RSF_FACTORS = {
    "CASH":                         0.00,
    "CENTRAL_BANK_RESERVES":        0.00,
    "L1_SOVEREIGN_UNENCUMBERED":    0.05,
    "L2A_UNENCUMBERED":             0.15,
    "L2B_UNENCUMBERED":             0.50,
    "LOANS_RETAIL_LT1Y":            0.50,
    "LOANS_RETAIL_GT1Y":            0.65,
    "LOANS_MORTGAGE_GT1Y":          0.65,
    "LOANS_CORPORATE_LT1Y":         0.50,
    "LOANS_CORPORATE_GT1Y":         0.85,
    "LOANS_FINANCIAL_LT1Y":         0.10,
    "LOANS_FINANCIAL_GT1Y":         0.85,
    "EQUITIES":                     0.85,
    "COMMODITIES":                  0.85,
    "OTHER_ASSETS":                 1.00,
    "OFF_BS_COMMITTED":             0.05,
}


# ---------------------------------------------------------------------------
# Helper: Build broadcast lookup DataFrames
# ---------------------------------------------------------------------------
def _build_lookup_df(spark_session, mapping, key_col, value_col):
    """Build a broadcast-ready DataFrame from a dict."""
    rows = [(k, float(v)) for k, v in mapping.items()]
    schema = StructType([
        StructField(key_col, StringType(), False),
        StructField(value_col, DoubleType(), False),
    ])
    return spark_session.createDataFrame(rows, schema)


# ============================================================================
# STAGE 1: Read Silver liquidity cash flow data
# ============================================================================

@dlt.table(
    name="liquidity_cash_flows",
    comment=(
        "BCBS 239 Principle 2 -- Validated liquidity cash flow data from Silver. "
        "Includes HQLA holdings, cash outflows, and cash inflows with counterparty "
        "and product classification for LCR/NSFR computation."
    ),
    table_properties={
        "quality": "gold",
        "pipelines.autoOptimize.managed": "true",
        "delta.enableChangeDataFeed": "true",
        "delta.deletedFileRetentionDuration": "2555 days",
        "regulatory.framework": "BCBS_239",
        "regulatory.data_domain": "liquidity_risk",
        "regulatory.classification": "HIGHLY_CONFIDENTIAL",
    },
)
@dlt.expect_all_or_drop({
    "valid_entity_id":        "entity_id IS NOT NULL",
    "valid_flow_type":        "flow_type IN ('HQLA', 'OUTFLOW', 'INFLOW', 'ASF', 'RSF')",
    "valid_category":         "category IS NOT NULL",
    "valid_amount":           "amount IS NOT NULL",
    "valid_reporting_date":   "reporting_date IS NOT NULL",
})
def liquidity_cash_flows():
    """
    Read Silver liquidity data. Expected columns:
    - entity_id: Legal entity
    - flow_type: HQLA | OUTFLOW | INFLOW | ASF | RSF
    - category: Classification key (matches lookup maps above)
    - amount: Cash amount in original currency
    - currency: ISO 4217
    - fx_rate_to_reporting: FX conversion factor
    - maturity_bucket: Time bucket (ON, 1W, 2W, 1M, 3M, 6M, 1Y, GT1Y)
    - counterparty_type: Retail, Wholesale, Financial, etc.
    - is_insured: Boolean for deposit insurance coverage
    - is_operational: Boolean for operational deposit classification
    - encumbrance_status: UNENCUMBERED | ENCUMBERED
    - reporting_date
    """
    flows = spark.read.table(f"{SILVER_CATALOG}.{SILVER_SCHEMA}.liquidity_cash_flows")

    if REPORTING_DATE != "latest":
        flows = flows.filter(F.col("reporting_date") == F.lit(REPORTING_DATE))
    else:
        max_date = flows.agg(F.max("reporting_date")).collect()[0][0]
        flows = flows.filter(F.col("reporting_date") == F.lit(max_date))

    # Normalize to reporting currency
    flows = flows.withColumn(
        "amount_rcy",
        F.col("amount") * F.coalesce(F.col("fx_rate_to_reporting"), F.lit(1.0)),
    )

    return flows


# ============================================================================
# STAGE 2: HQLA Calculation with Haircuts
# ============================================================================

@dlt.table(
    name="hqla_by_entity",
    comment=(
        "Basel III LCR numerator -- HQLA stock after regulatory haircuts. "
        "Level 1: 0% haircut. Level 2A: 15%. Level 2B: 25-50%. "
        "Composition caps applied: L2 <= 40%, L2B <= 15% of adjusted HQLA."
    ),
    table_properties={
        "quality": "gold",
        "pipelines.autoOptimize.managed": "true",
        "delta.enableChangeDataFeed": "true",
        "delta.deletedFileRetentionDuration": "2555 days",
        "regulatory.framework": "BCBS_239",
        "regulatory.data_domain": "liquidity_risk",
        "regulatory.lineage": "liquidity_cash_flows -> hqla_by_entity",
    },
)
def hqla_by_entity():
    """
    Calculate HQLA stock per entity after haircuts and composition caps.

    Steps:
    1. Apply haircuts: HQLA_adjusted = amount * (1 - haircut)
    2. Categorize into Level 1, Level 2A, Level 2B
    3. Apply composition caps:
       - Level 2 total (2A + 2B) <= 2/3 * Level 1 (equivalent to L2 <= 40% of total)
       - Level 2B <= 15/85 * (Level 1 + adjusted Level 2A)
    """
    flows = dlt.read("liquidity_cash_flows")
    haircut_df = _build_lookup_df(spark, HQLA_HAIRCUTS, "category", "haircut").hint("broadcast")

    # Filter to HQLA items only
    hqla = flows.filter(F.col("flow_type") == "HQLA")

    # Apply haircuts
    hqla = hqla.join(haircut_df, on="category", how="left").withColumn(
        "haircut", F.coalesce(F.col("haircut"), F.lit(0.0))
    ).withColumn(
        "hqla_after_haircut",
        F.col("amount_rcy") * (F.lit(1.0) - F.col("haircut")),
    )

    # Classify into levels
    hqla = hqla.withColumn(
        "hqla_level",
        F.when(F.col("category").startswith("L1_"), F.lit("LEVEL_1"))
        .when(F.col("category").startswith("L2A_"), F.lit("LEVEL_2A"))
        .when(F.col("category").startswith("L2B_"), F.lit("LEVEL_2B"))
        .otherwise(F.lit("UNCLASSIFIED")),
    )

    # Aggregate by entity and level
    hqla_by_level = hqla.groupBy(
        "entity_id", "hqla_level", "reporting_date"
    ).agg(
        F.sum("amount_rcy").alias("gross_amount"),
        F.sum("hqla_after_haircut").alias("amount_after_haircut"),
        F.count("*").alias("asset_count"),
    )

    # Pivot to get L1, L2A, L2B columns per entity for cap calculation
    hqla_pivot = hqla_by_level.groupBy("entity_id", "reporting_date").pivot(
        "hqla_level", ["LEVEL_1", "LEVEL_2A", "LEVEL_2B"]
    ).agg(F.sum("amount_after_haircut"))

    hqla_pivot = (
        hqla_pivot
        .withColumn("l1", F.coalesce(F.col("LEVEL_1"), F.lit(0.0)))
        .withColumn("l2a", F.coalesce(F.col("LEVEL_2A"), F.lit(0.0)))
        .withColumn("l2b", F.coalesce(F.col("LEVEL_2B"), F.lit(0.0)))
    )

    # Apply composition caps
    hqla_pivot = (
        hqla_pivot
        # Step 1: Cap L2B at 15% of total HQLA
        .withColumn(
            "l2b_capped",
            F.least(
                F.col("l2b"),
                (F.lit(HQLA_L2B_CAP) / F.lit(1.0 - HQLA_L2B_CAP))
                * (F.col("l1") + F.col("l2a")),
            ),
        )
        # Step 2: Cap total L2 (L2A + capped L2B) at 40% of total HQLA
        .withColumn(
            "l2_total_uncapped",
            F.col("l2a") + F.col("l2b_capped"),
        )
        .withColumn(
            "l2_total_capped",
            F.least(
                F.col("l2_total_uncapped"),
                (F.lit(HQLA_L2_CAP) / F.lit(1.0 - HQLA_L2_CAP)) * F.col("l1"),
            ),
        )
        .withColumn(
            "l2a_capped",
            F.least(F.col("l2a"), F.col("l2_total_capped") - F.col("l2b_capped")),
        )
        .withColumn(
            "total_hqla",
            F.col("l1") + F.col("l2_total_capped"),
        )
    )

    return hqla_pivot


# ============================================================================
# STAGE 3: Cash Outflows (30-day stress scenario)
# ============================================================================

@dlt.table(
    name="cash_outflows_stressed",
    comment=(
        "Basel III LCR -- Stressed cash outflows over 30-day horizon. "
        "Run-off rates applied by counterparty and product type."
    ),
    table_properties={
        "quality": "gold",
        "pipelines.autoOptimize.managed": "true",
        "delta.enableChangeDataFeed": "true",
        "delta.deletedFileRetentionDuration": "2555 days",
        "regulatory.framework": "BCBS_239",
        "regulatory.data_domain": "liquidity_risk",
        "regulatory.lineage": "liquidity_cash_flows -> cash_outflows_stressed",
    },
)
def cash_outflows_stressed():
    """Apply run-off rates to calculate stressed cash outflows within 30-day horizon."""
    flows = dlt.read("liquidity_cash_flows")
    runoff_df = _build_lookup_df(
        spark, OUTFLOW_RUNOFF_RATES, "category", "runoff_rate"
    ).hint("broadcast")

    outflows = flows.filter(F.col("flow_type") == "OUTFLOW")

    outflows = outflows.join(runoff_df, on="category", how="left").withColumn(
        "runoff_rate", F.coalesce(F.col("runoff_rate"), F.lit(1.0))
    ).withColumn(
        "stressed_outflow",
        F.col("amount_rcy") * F.col("runoff_rate"),
    )

    outflows_agg = outflows.groupBy(
        "entity_id", "category", "counterparty_type", "reporting_date"
    ).agg(
        F.sum("amount_rcy").alias("gross_outflow"),
        F.sum("stressed_outflow").alias("stressed_outflow"),
        F.first("runoff_rate").alias("runoff_rate"),
        F.count("*").alias("flow_count"),
    )

    return outflows_agg


# ============================================================================
# STAGE 4: Cash Inflows (capped at 75% of outflows)
# ============================================================================

@dlt.table(
    name="cash_inflows",
    comment=(
        "Basel III LCR -- Cash inflows within 30-day horizon. "
        "Inflows are capped at 75% of total gross outflows per Basel III rules."
    ),
    table_properties={
        "quality": "gold",
        "pipelines.autoOptimize.managed": "true",
        "delta.enableChangeDataFeed": "true",
        "delta.deletedFileRetentionDuration": "2555 days",
        "regulatory.framework": "BCBS_239",
        "regulatory.data_domain": "liquidity_risk",
        "regulatory.lineage": "liquidity_cash_flows -> cash_inflows",
    },
)
def cash_inflows():
    """
    Calculate cash inflows with applicable inflow rates.
    The inflow cap (75% of gross outflows) is applied at the LCR calculation stage.
    """
    flows = dlt.read("liquidity_cash_flows")
    inflow_df = _build_lookup_df(
        spark, INFLOW_RATES, "category", "inflow_rate"
    ).hint("broadcast")

    inflows = flows.filter(F.col("flow_type") == "INFLOW")

    inflows = inflows.join(inflow_df, on="category", how="left").withColumn(
        "inflow_rate", F.coalesce(F.col("inflow_rate"), F.lit(0.50))
    ).withColumn(
        "recognized_inflow",
        F.col("amount_rcy") * F.col("inflow_rate"),
    )

    inflows_agg = inflows.groupBy(
        "entity_id", "category", "counterparty_type", "reporting_date"
    ).agg(
        F.sum("amount_rcy").alias("gross_inflow"),
        F.sum("recognized_inflow").alias("recognized_inflow"),
        F.first("inflow_rate").alias("inflow_rate"),
        F.count("*").alias("flow_count"),
    )

    return inflows_agg


# ============================================================================
# STAGE 5: LCR Calculation
# ============================================================================

@dlt.table(
    name="lcr_metrics",
    comment=(
        "Basel III LCR = HQLA / Net Cash Outflows (30-day stress). "
        "Net outflows = Total stressed outflows - min(Total inflows, 75% * gross outflows). "
        "Minimum requirement: 100%."
    ),
    table_properties={
        "quality": "gold",
        "pipelines.autoOptimize.managed": "true",
        "delta.enableChangeDataFeed": "true",
        "delta.deletedFileRetentionDuration": "2555 days",
        "regulatory.framework": "BCBS_239",
        "regulatory.data_domain": "liquidity_risk",
        "regulatory.report_type": "LCR",
        "regulatory.lineage": "hqla_by_entity + cash_outflows + cash_inflows -> lcr_metrics",
    },
)
@dlt.expect_all({
    "positive_hqla": "total_hqla > 0",
    "positive_net_outflows": "net_cash_outflows > 0",
})
def lcr_metrics():
    """
    LCR = Total HQLA / Total Net Cash Outflows

    Net Cash Outflows = Total Stressed Outflows - min(Total Inflows, 75% * Gross Outflows)
    """
    hqla = dlt.read("hqla_by_entity")
    outflows = dlt.read("cash_outflows_stressed")
    inflows = dlt.read("cash_inflows")

    # Aggregate outflows to entity level
    entity_outflows = outflows.groupBy("entity_id", "reporting_date").agg(
        F.sum("gross_outflow").alias("total_gross_outflow"),
        F.sum("stressed_outflow").alias("total_stressed_outflow"),
    )

    # Aggregate inflows to entity level
    entity_inflows = inflows.groupBy("entity_id", "reporting_date").agg(
        F.sum("gross_inflow").alias("total_gross_inflow"),
        F.sum("recognized_inflow").alias("total_recognized_inflow"),
    )

    # Join all components
    lcr = (
        hqla.select("entity_id", "reporting_date", "total_hqla", "l1", "l2a_capped", "l2b_capped")
        .join(entity_outflows, on=["entity_id", "reporting_date"], how="inner")
        .join(entity_inflows, on=["entity_id", "reporting_date"], how="left")
    )

    lcr = (
        lcr
        .withColumn(
            "total_recognized_inflow",
            F.coalesce(F.col("total_recognized_inflow"), F.lit(0.0)),
        )
        .withColumn(
            "total_gross_inflow",
            F.coalesce(F.col("total_gross_inflow"), F.lit(0.0)),
        )
        # Apply 75% inflow cap
        .withColumn(
            "inflow_cap",
            F.col("total_gross_outflow") * F.lit(INFLOW_CAP_RATIO),
        )
        .withColumn(
            "capped_inflow",
            F.least(F.col("total_recognized_inflow"), F.col("inflow_cap")),
        )
        # Net cash outflows
        .withColumn(
            "net_cash_outflows",
            F.greatest(
                F.lit(0.0),
                F.col("total_stressed_outflow") - F.col("capped_inflow"),
            ),
        )
        # LCR ratio
        .withColumn(
            "lcr_ratio",
            F.when(
                F.col("net_cash_outflows") > 0,
                F.col("total_hqla") / F.col("net_cash_outflows"),
            ).otherwise(F.lit(None)),
        )
        .withColumn(
            "meets_lcr_minimum",
            F.col("lcr_ratio") >= F.lit(LCR_MINIMUM_RATIO),
        )
        .withColumn("lcr_minimum_requirement", F.lit(LCR_MINIMUM_RATIO))
        .withColumn("stress_horizon_days", F.lit(LCR_STRESS_HORIZON_DAYS))
        .withColumn("reporting_currency", F.lit(REPORTING_CURRENCY))
        .withColumn("pipeline_run_ts", F.current_timestamp())
    )

    return lcr


# ============================================================================
# STAGE 6: NSFR -- Available Stable Funding
# ============================================================================

@dlt.table(
    name="nsfr_available_stable_funding",
    comment=(
        "Basel III NSFR numerator -- Available Stable Funding (ASF). "
        "ASF = sum(funding_amount * ASF_factor) by category."
    ),
    table_properties={
        "quality": "gold",
        "delta.enableChangeDataFeed": "true",
        "delta.deletedFileRetentionDuration": "2555 days",
        "regulatory.framework": "BCBS_239",
        "regulatory.data_domain": "liquidity_risk",
        "regulatory.lineage": "liquidity_cash_flows -> nsfr_available_stable_funding",
    },
)
def nsfr_available_stable_funding():
    """Calculate Available Stable Funding weighted by ASF factors."""
    flows = dlt.read("liquidity_cash_flows")
    asf_df = _build_lookup_df(spark, ASF_FACTORS, "category", "asf_factor").hint("broadcast")

    asf = flows.filter(F.col("flow_type") == "ASF")

    asf = asf.join(asf_df, on="category", how="left").withColumn(
        "asf_factor", F.coalesce(F.col("asf_factor"), F.lit(0.0))
    ).withColumn(
        "weighted_asf",
        F.col("amount_rcy") * F.col("asf_factor"),
    )

    return asf.groupBy(
        "entity_id", "category", "reporting_date"
    ).agg(
        F.sum("amount_rcy").alias("gross_funding"),
        F.sum("weighted_asf").alias("weighted_asf"),
        F.first("asf_factor").alias("asf_factor"),
        F.count("*").alias("item_count"),
    )


# ============================================================================
# STAGE 7: NSFR -- Required Stable Funding
# ============================================================================

@dlt.table(
    name="nsfr_required_stable_funding",
    comment=(
        "Basel III NSFR denominator -- Required Stable Funding (RSF). "
        "RSF = sum(asset_amount * RSF_factor) by category."
    ),
    table_properties={
        "quality": "gold",
        "delta.enableChangeDataFeed": "true",
        "delta.deletedFileRetentionDuration": "2555 days",
        "regulatory.framework": "BCBS_239",
        "regulatory.data_domain": "liquidity_risk",
        "regulatory.lineage": "liquidity_cash_flows -> nsfr_required_stable_funding",
    },
)
def nsfr_required_stable_funding():
    """Calculate Required Stable Funding weighted by RSF factors."""
    flows = dlt.read("liquidity_cash_flows")
    rsf_df = _build_lookup_df(spark, RSF_FACTORS, "category", "rsf_factor").hint("broadcast")

    rsf = flows.filter(F.col("flow_type") == "RSF")

    rsf = rsf.join(rsf_df, on="category", how="left").withColumn(
        "rsf_factor", F.coalesce(F.col("rsf_factor"), F.lit(1.0))
    ).withColumn(
        "weighted_rsf",
        F.col("amount_rcy") * F.col("rsf_factor"),
    )

    return rsf.groupBy(
        "entity_id", "category", "reporting_date"
    ).agg(
        F.sum("amount_rcy").alias("gross_asset_amount"),
        F.sum("weighted_rsf").alias("weighted_rsf"),
        F.first("rsf_factor").alias("rsf_factor"),
        F.count("*").alias("item_count"),
    )


# ============================================================================
# STAGE 8: Combined LCR + NSFR Output (Gold)
# ============================================================================

@dlt.table(
    name="lcr_nsfr_metrics",
    comment=(
        "BCBS 239 -- Final Gold liquidity risk metrics: LCR and NSFR combined. "
        "This is the primary regulatory reporting output for liquidity risk. "
        "LCR >= 100% and NSFR >= 100% are the minimum requirements."
    ),
    table_properties={
        "quality": "gold",
        "pipelines.autoOptimize.managed": "true",
        "delta.enableChangeDataFeed": "true",
        "delta.deletedFileRetentionDuration": "2555 days",
        "regulatory.framework": "BCBS_239",
        "regulatory.data_domain": "liquidity_risk",
        "regulatory.report_type": "LCR_NSFR",
        "regulatory.destination_schema": f"regulatory.{GOLD_SCHEMA}",
        "regulatory.classification": "HIGHLY_CONFIDENTIAL",
        "regulatory.lineage": "lcr_metrics + nsfr_* -> lcr_nsfr_metrics",
    },
)
@dlt.expect_all({
    "lcr_calculated": "lcr_ratio IS NOT NULL",
    "nsfr_calculated": "nsfr_ratio IS NOT NULL",
})
def lcr_nsfr_metrics():
    """
    Combine LCR and NSFR into a single entity-level liquidity metrics table.

    Output columns:
    - LCR: total_hqla, net_cash_outflows, lcr_ratio, meets_lcr_minimum
    - NSFR: total_asf, total_rsf, nsfr_ratio, meets_nsfr_minimum
    - Flags and metadata
    """
    lcr = dlt.read("lcr_metrics")

    # Aggregate NSFR components to entity level
    asf = dlt.read("nsfr_available_stable_funding").groupBy(
        "entity_id", "reporting_date"
    ).agg(F.sum("weighted_asf").alias("total_asf"))

    rsf = dlt.read("nsfr_required_stable_funding").groupBy(
        "entity_id", "reporting_date"
    ).agg(F.sum("weighted_rsf").alias("total_rsf"))

    # Join LCR with NSFR
    combined = (
        lcr.join(asf, on=["entity_id", "reporting_date"], how="left")
        .join(rsf, on=["entity_id", "reporting_date"], how="left")
    )

    combined = (
        combined
        .withColumn("total_asf", F.coalesce(F.col("total_asf"), F.lit(0.0)))
        .withColumn("total_rsf", F.coalesce(F.col("total_rsf"), F.lit(0.0)))
        .withColumn(
            "nsfr_ratio",
            F.when(
                F.col("total_rsf") > 0,
                F.col("total_asf") / F.col("total_rsf"),
            ).otherwise(F.lit(None)),
        )
        .withColumn(
            "meets_nsfr_minimum",
            F.col("nsfr_ratio") >= F.lit(NSFR_MINIMUM_RATIO),
        )
        .withColumn("nsfr_minimum_requirement", F.lit(NSFR_MINIMUM_RATIO))
        .withColumn("consolidation_scope", F.lit(CONSOLIDATION_SCOPE))
        # Overall liquidity compliance flag
        .withColumn(
            "liquidity_compliant",
            F.col("meets_lcr_minimum") & F.col("meets_nsfr_minimum"),
        )
    )

    return combined
