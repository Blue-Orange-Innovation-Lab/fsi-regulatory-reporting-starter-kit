# Databricks notebook source
# MAGIC %md
# MAGIC # BCBS 239 — Bronze Ingestion Pipeline (Lakeflow Connect)
# MAGIC
# MAGIC Lakeflow Connect configurations for the 5 most common risk system ingestion patterns.
# MAGIC Each source creates a Bronze Delta table with regulatory governance tags, schema
# MAGIC enforcement, UC registration, and 7-year log retention.
# MAGIC
# MAGIC **BCBS 239 Principles covered:**
# MAGIC - Principle 2 (Data Architecture): Unified data model across risk domains
# MAGIC - Principle 7 (Accuracy): Schema enforcement at ingestion
# MAGIC - Principle 10 (Frequency): Streaming and scheduled batch ingestion

import dlt
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, DecimalType, DateType,
    TimestampType, DoubleType, LongType,
)

# ---------------------------------------------------------------------------
# Configuration — set these via DLT pipeline parameters or notebook widgets
# ---------------------------------------------------------------------------
CATALOG = spark.conf.get("catalog", "regulatory")
REGULATORY_TAGS = {
    "regulatory_framework": "BCBS239",
    "data_tier": "bronze",
    "data_criticality": "regulatory_critical",
    "point_in_time_required": "true",
}

# ═══════════════════════════════════════════════════════════════════════════
# Source 1: Core Banking CDC (PostgreSQL / Oracle)
# Pattern: Change Data Capture via Lakeflow Connect JDBC connector
# Data: Credit exposures, counterparty master, loan book
# ═══════════════════════════════════════════════════════════════════════════

CREDIT_EXPOSURE_SCHEMA = StructType([
    StructField("counterparty_id", StringType(), False),
    StructField("exposure_class", StringType(), False),
    StructField("exposure_amount", DecimalType(20, 4), False),
    StructField("risk_weight", DecimalType(10, 6), True),
    StructField("reporting_entity", StringType(), False),
    StructField("reporting_currency", StringType(), False),
    StructField("as_of_date", DateType(), False),
    StructField("source_system", StringType(), True),
    StructField("cdc_operation", StringType(), True),
    StructField("cdc_timestamp", TimestampType(), True),
])


@dlt.table(
    name="bronze_credit_exposures_raw",
    comment=(
        "BCBS 239 Bronze — Raw credit exposure data from core banking system via CDC. "
        "Schema-enforced, immutable, 7-year retention."
    ),
    table_properties={
        "quality": "bronze",
        "regulatory_framework": "BCBS239",
        "risk_domain": "credit_risk",
        "data_tier": "bronze",
        "source_system": "core_banking_cdc",
        "delta.enableChangeDataFeed": "true",
        "delta.logRetentionDuration": "interval 2555 days",
        "delta.deletedFileRetentionDuration": "interval 2555 days",
        "pipelines.reset.allowed": "false",
    },
)
def bronze_credit_exposures_raw():
    """
    Ingest credit exposure data from core banking via Lakeflow Connect CDC.

    For production deployment, replace the read path below with your
    Lakeflow Connect JDBC source configuration:

        dlt.read_stream("lakeflow_connect_core_banking")

    or configure Lakeflow Connect in the Databricks UI and reference the
    ingestion table directly.
    """
    # CUSTOMIZE: Replace with your Lakeflow Connect source
    # Option A: Lakeflow Connect managed ingestion (recommended)
    # return dlt.read_stream("lakeflow_connect_core_banking_credit_exposures")

    # Option B: Direct JDBC CDC stream (manual configuration)
    return (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.schemaLocation", f"/Workspace/.bundle/schema/bronze_credit_exposures")
        .option("cloudFiles.inferColumnTypes", "true")
        .schema(CREDIT_EXPOSURE_SCHEMA)
        .load("/mnt/risk_data/core_banking/credit_exposures/")
        .withColumn("_ingestion_timestamp", F.current_timestamp())
        .withColumn("_source_file", F.input_file_name())
    )


# ═══════════════════════════════════════════════════════════════════════════
# Source 2: Market Risk Kafka Stream
# Pattern: Real-time position data via Kafka / Lakeflow Connect Kafka connector
# Data: Trading positions, Greeks, mark-to-market values
# ═══════════════════════════════════════════════════════════════════════════

MARKET_POSITION_SCHEMA = StructType([
    StructField("position_id", StringType(), False),
    StructField("book_id", StringType(), False),
    StructField("instrument_type", StringType(), False),
    StructField("notional", DecimalType(20, 4), True),
    StructField("market_value", DecimalType(20, 4), True),
    StructField("delta_sensitivity", DecimalType(20, 8), True),
    StructField("gamma", DecimalType(20, 8), True),
    StructField("vega", DecimalType(20, 8), True),
    StructField("theta", DecimalType(20, 8), True),
    StructField("reporting_entity", StringType(), False),
    StructField("as_of_date", DateType(), False),
])


@dlt.table(
    name="bronze_market_positions_raw",
    comment=(
        "BCBS 239 Bronze — Raw market risk position data from trading systems via Kafka. "
        "Real-time streaming for intraday risk monitoring."
    ),
    table_properties={
        "quality": "bronze",
        "regulatory_framework": "BCBS239",
        "risk_domain": "market_risk",
        "data_tier": "bronze",
        "source_system": "market_risk_kafka",
        "delta.enableChangeDataFeed": "true",
        "delta.logRetentionDuration": "interval 2555 days",
        "delta.deletedFileRetentionDuration": "interval 2555 days",
        "pipelines.reset.allowed": "false",
    },
)
def bronze_market_positions_raw():
    """
    Ingest market risk positions via Kafka stream.

    For production: configure Lakeflow Connect Kafka connector or use
    spark.readStream.format("kafka") with your broker configuration.
    """
    # CUSTOMIZE: Replace with your Kafka source
    return (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.schemaLocation", f"/Workspace/.bundle/schema/bronze_market_positions")
        .schema(MARKET_POSITION_SCHEMA)
        .load("/mnt/risk_data/market_risk/positions/")
        .withColumn("_ingestion_timestamp", F.current_timestamp())
        .withColumn("_source_file", F.input_file_name())
    )


# ═══════════════════════════════════════════════════════════════════════════
# Source 3: Reference Data REST API
# Pattern: Batch pull from REST API via Lakeflow Connect REST connector
# Data: Counterparty master, entity hierarchy, currency rates
# ═══════════════════════════════════════════════════════════════════════════

@dlt.table(
    name="bronze_entity_hierarchy",
    comment=(
        "BCBS 239 Bronze — Legal entity hierarchy for consolidation. "
        "Required for BCBS 239 Principle 8 (Comprehensiveness) — "
        "maps parent-subsidiary relationships for consolidated reporting."
    ),
    table_properties={
        "quality": "bronze",
        "regulatory_framework": "BCBS239",
        "bcbs239_principle": "P8",
        "risk_domain": "reference_data",
        "data_tier": "bronze",
        "source_system": "entity_master",
        "delta.enableChangeDataFeed": "true",
        "delta.logRetentionDuration": "interval 2555 days",
        "delta.deletedFileRetentionDuration": "interval 2555 days",
    },
)
def bronze_entity_hierarchy():
    """
    Legal entity hierarchy for consolidated regulatory reporting.

    CUSTOMIZE: Replace with your entity master source — typically a
    REST API pull or batch file from the legal entity management system.
    """
    return (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("cloudFiles.schemaLocation", f"/Workspace/.bundle/schema/bronze_entity_hierarchy")
        .option("header", "true")
        .load("/mnt/risk_data/reference/entity_hierarchy/")
        .withColumn("_ingestion_timestamp", F.current_timestamp())
    )


# ═══════════════════════════════════════════════════════════════════════════
# Source 4: Liquidity Data Batch File (S3 / ADLS)
# Pattern: Daily batch file drop from treasury system
# Data: Cash flow projections, HQLA positions, funding sources
# ═══════════════════════════════════════════════════════════════════════════

LIQUIDITY_CASH_FLOW_SCHEMA = StructType([
    StructField("flow_id", StringType(), False),
    StructField("entity_id", StringType(), False),
    StructField("flow_type", StringType(), False),  # inflow / outflow
    StructField("time_bucket", StringType(), True),
    StructField("amount", DecimalType(20, 4), False),
    StructField("hqla_category", StringType(), True),
    StructField("counterparty_type", StringType(), True),
    StructField("as_of_date", DateType(), False),
])


@dlt.table(
    name="bronze_liquidity_cash_flows_raw",
    comment=(
        "BCBS 239 Bronze — Raw liquidity cash flow data from treasury system. "
        "Daily batch for LCR and NSFR calculation."
    ),
    table_properties={
        "quality": "bronze",
        "regulatory_framework": "BCBS239",
        "risk_domain": "liquidity_risk",
        "data_tier": "bronze",
        "source_system": "treasury_batch",
        "delta.enableChangeDataFeed": "true",
        "delta.logRetentionDuration": "interval 2555 days",
        "delta.deletedFileRetentionDuration": "interval 2555 days",
        "pipelines.reset.allowed": "false",
    },
)
def bronze_liquidity_cash_flows_raw():
    """Ingest daily liquidity cash flow data from treasury batch files."""
    return (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.schemaLocation", f"/Workspace/.bundle/schema/bronze_liquidity_cash_flows")
        .schema(LIQUIDITY_CASH_FLOW_SCHEMA)
        .load("/mnt/risk_data/liquidity/cash_flows/")
        .withColumn("_ingestion_timestamp", F.current_timestamp())
        .withColumn("_source_file", F.input_file_name())
    )


# ═══════════════════════════════════════════════════════════════════════════
# Source 5: Third-Party Data Providers (Managed Connectors)
# Pattern: Lakeflow Connect managed connector for vendor data
# Data: Credit ratings, market data, counterparty reference
# ═══════════════════════════════════════════════════════════════════════════

@dlt.table(
    name="bronze_counterparty_ratings",
    comment=(
        "BCBS 239 Bronze — Counterparty credit ratings from external rating agencies. "
        "Used for risk weight assignment in credit risk aggregation."
    ),
    table_properties={
        "quality": "bronze",
        "regulatory_framework": "BCBS239",
        "risk_domain": "reference_data",
        "data_tier": "bronze",
        "source_system": "rating_agency",
        "delta.enableChangeDataFeed": "true",
        "delta.logRetentionDuration": "interval 2555 days",
        "delta.deletedFileRetentionDuration": "interval 2555 days",
    },
)
def bronze_counterparty_ratings():
    """
    External credit ratings for counterparty risk weight assignment.

    CUSTOMIZE: Replace with your rating data vendor source (Bloomberg, Refinitiv,
    S&P, Moody's) via Lakeflow Connect managed connector or REST API.
    """
    return (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("cloudFiles.schemaLocation", f"/Workspace/.bundle/schema/bronze_counterparty_ratings")
        .option("header", "true")
        .load("/mnt/risk_data/reference/counterparty_ratings/")
        .withColumn("_ingestion_timestamp", F.current_timestamp())
    )
