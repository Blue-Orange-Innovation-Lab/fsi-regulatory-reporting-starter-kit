# Databricks notebook source
# MAGIC %md
# MAGIC # BCBS 239 — Liquidity Risk Aggregation Pipeline
# MAGIC
# MAGIC Calculates LCR (Liquidity Coverage Ratio) and NSFR (Net Stable Funding Ratio)
# MAGIC from validated Silver liquidity cash flow data.
# MAGIC
# MAGIC **BCBS 239 Principles covered:**
# MAGIC - Principle 6 (Completeness): All cash flow types and entities included
# MAGIC - Principle 8 (Comprehensiveness): Cross-entity liquidity aggregation
# MAGIC - Principle 10 (Frequency): Daily LCR, monthly NSFR

import dlt
from pyspark.sql import functions as F

# Basel III HQLA haircuts by category
HQLA_HAIRCUTS = {
    "level_1": 0.00,
    "level_2a": 0.15,
    "level_2b_rmbs": 0.25,
    "level_2b_corporate": 0.50,
}

# 30-day stress cash outflow run-off rates
OUTFLOW_RUNOFF_RATES = {
    "retail_stable": 0.05,
    "retail_less_stable": 0.10,
    "sme_stable": 0.05,
    "sme_less_stable": 0.10,
    "operational_fi": 0.25,
    "non_operational_fi": 0.75,
    "secured_lending": 0.00,
    "committed_facility": 0.30,
    "committed_liquidity": 1.00,
    "other": 1.00,
}

# Cash inflow rates
INFLOW_RATES = {
    "secured_lending_l1": 0.00,
    "secured_lending_l2": 0.15,
    "performing_loans": 0.50,
    "fi_operational": 0.00,
    "fi_non_operational": 1.00,
    "other": 0.50,
}


@dlt.table(
    name="hqla_by_category",
    comment="BCBS 239 — High Quality Liquid Assets by category with Basel III haircuts",
    table_properties={
        "quality": "gold",
        "regulatory_framework": "BCBS239",
        "bcbs239_principle": "P6_P8",
        "risk_domain": "liquidity_risk",
        "pipelines.reset.allowed": "false",
    },
)
def hqla_by_category():
    cash_flows = dlt.read("silver_liquidity_cash_flows")
    hqla = cash_flows.filter(F.col("hqla_category").isNotNull())

    haircut_data = [(k, v) for k, v in HQLA_HAIRCUTS.items()]
    haircut_df = hqla.sparkSession.createDataFrame(haircut_data, ["hqla_category", "haircut_rate"])

    return (
        hqla.join(haircut_df, "hqla_category", "left")
        .withColumn("haircut_rate", F.coalesce(F.col("haircut_rate"), F.lit(0.50)))
        .groupBy("entity_id", "hqla_category", "as_of_date")
        .agg(
            F.sum("amount").alias("gross_hqla"),
            F.first("haircut_rate").alias("haircut_rate"),
        )
        .withColumn("adjusted_hqla", F.col("gross_hqla") * (1 - F.col("haircut_rate")))
    )


@dlt.table(
    name="cash_outflows_stressed",
    comment="BCBS 239 — 30-day stressed cash outflows with Basel III run-off rates",
    table_properties={
        "quality": "gold",
        "regulatory_framework": "BCBS239",
        "bcbs239_principle": "P6",
        "risk_domain": "liquidity_risk",
    },
)
def cash_outflows_stressed():
    cash_flows = dlt.read("silver_liquidity_cash_flows")
    outflows = cash_flows.filter(F.col("flow_type") == "outflow")

    runoff_data = [(k, v) for k, v in OUTFLOW_RUNOFF_RATES.items()]
    runoff_df = outflows.sparkSession.createDataFrame(runoff_data, ["counterparty_type", "runoff_rate"])

    return (
        outflows.join(runoff_df, "counterparty_type", "left")
        .withColumn("runoff_rate", F.coalesce(F.col("runoff_rate"), F.lit(1.0)))
        .withColumn("stressed_outflow", F.col("amount") * F.col("runoff_rate"))
        .groupBy("entity_id", "counterparty_type", "as_of_date")
        .agg(
            F.sum("amount").alias("gross_outflow"),
            F.sum("stressed_outflow").alias("stressed_outflow"),
            F.first("runoff_rate").alias("runoff_rate"),
        )
    )


@dlt.table(
    name="cash_inflows_stressed",
    comment="BCBS 239 — 30-day stressed cash inflows (capped at 75% of outflows per LCR rules)",
    table_properties={
        "quality": "gold",
        "regulatory_framework": "BCBS239",
        "bcbs239_principle": "P6",
        "risk_domain": "liquidity_risk",
    },
)
def cash_inflows_stressed():
    cash_flows = dlt.read("silver_liquidity_cash_flows")
    inflows = cash_flows.filter(F.col("flow_type") == "inflow")

    inflow_data = [(k, v) for k, v in INFLOW_RATES.items()]
    inflow_df = inflows.sparkSession.createDataFrame(inflow_data, ["counterparty_type", "inflow_rate"])

    return (
        inflows.join(inflow_df, "counterparty_type", "left")
        .withColumn("inflow_rate", F.coalesce(F.col("inflow_rate"), F.lit(0.50)))
        .withColumn("stressed_inflow", F.col("amount") * F.col("inflow_rate"))
        .groupBy("entity_id", "counterparty_type", "as_of_date")
        .agg(
            F.sum("amount").alias("gross_inflow"),
            F.sum("stressed_inflow").alias("stressed_inflow"),
            F.first("inflow_rate").alias("inflow_rate"),
        )
    )


@dlt.table(
    name="lcr_nsfr_metrics",
    comment=(
        "BCBS 239 Gold — LCR and NSFR metrics by entity. "
        "LCR = Total HQLA / Net Cash Outflows (30-day stress). "
        "Minimum regulatory requirement: LCR >= 100%, NSFR >= 100%."
    ),
    table_properties={
        "quality": "gold",
        "regulatory_framework": "BCBS239",
        "bcbs239_principle": "P6_P7_P8",
        "risk_domain": "liquidity_risk",
        "data_criticality": "regulatory_critical",
        "point_in_time_required": "true",
        "delta.enableChangeDataFeed": "true",
        "delta.logRetentionDuration": "interval 2555 days",
        "delta.deletedFileRetentionDuration": "interval 2555 days",
        "pipelines.reset.allowed": "false",
    },
)
def lcr_nsfr_metrics():
    hqla = dlt.read("hqla_by_category")
    outflows = dlt.read("cash_outflows_stressed")
    inflows = dlt.read("cash_inflows_stressed")

    total_hqla = hqla.groupBy("entity_id", "as_of_date").agg(
        F.sum("adjusted_hqla").alias("total_hqla")
    )
    total_outflows = outflows.groupBy("entity_id", "as_of_date").agg(
        F.sum("stressed_outflow").alias("total_stressed_outflows")
    )
    total_inflows = inflows.groupBy("entity_id", "as_of_date").agg(
        F.sum("stressed_inflow").alias("total_stressed_inflows")
    )

    return (
        total_hqla
        .join(total_outflows, ["entity_id", "as_of_date"], "left")
        .join(total_inflows, ["entity_id", "as_of_date"], "left")
        .fillna(0, subset=["total_stressed_outflows", "total_stressed_inflows"])
        .withColumn(
            "capped_inflows",
            F.least(F.col("total_stressed_inflows"), F.col("total_stressed_outflows") * 0.75),
        )
        .withColumn(
            "net_cash_outflows",
            F.greatest(F.col("total_stressed_outflows") - F.col("capped_inflows"), F.lit(1)),
        )
        .withColumn("lcr_ratio", F.col("total_hqla") / F.col("net_cash_outflows"))
        # NSFR requires client-specific ASF/RSF classification
        .withColumn("nsfr_ratio", F.lit(None).cast("decimal(10,6)"))
        .withColumn("total_asf", F.lit(None).cast("decimal(20,4)"))
        .withColumn("total_rsf", F.lit(None).cast("decimal(20,4)"))
        .withColumn("reporting_date", F.col("as_of_date"))
        .select(
            "entity_id", "lcr_ratio", "nsfr_ratio", "total_hqla",
            F.col("net_cash_outflows").alias("total_net_outflows"),
            "total_asf", "total_rsf", "reporting_date",
        )
    )
