# Databricks notebook source
# MAGIC %md
# MAGIC # Lakeflow Ingestion Configuration (BCBS 239 Bronze Layer)
# MAGIC
# MAGIC **Regulatory Framework**: BCBS 239 / DORA
# MAGIC - **Principle 1 (Governance)**: All ingested data tagged with source, classification, and lineage
# MAGIC - **Principle 2 (Data Architecture)**: Bronze layer with schema enforcement and UC registration
# MAGIC - **Principle 5 (Timeliness)**: CDC and streaming for near-real-time data availability
# MAGIC - **DORA Art. 10**: PII detection, data classification, and retention policies enforced at ingestion
# MAGIC
# MAGIC **Source Patterns**:
# MAGIC 1. Core banking CDC (PostgreSQL/Oracle) via Lakeflow Connect
# MAGIC 2. Market risk Kafka streams
# MAGIC 3. Reference data REST API
# MAGIC 4. Entity hierarchy batch files (S3/ADLS)
# MAGIC 5. Third-party data providers
# MAGIC
# MAGIC Each source creates a Bronze Delta table with regulatory tags, CDF enabled,
# MAGIC and 7-year retention for regulatory archival.

# COMMAND ----------

import dlt
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, DateType,
    TimestampType, LongType, BooleanType, IntegerType, DecimalType,
    MapType,
)

# COMMAND ----------
# MAGIC %md
# MAGIC ## Global Ingestion Parameters

# COMMAND ----------

# -- Catalog / schema targets ------------------------------------------------
BRONZE_CATALOG = spark.conf.get("regulatory.bronze_catalog", "bronze")
BRONZE_SCHEMA = spark.conf.get("regulatory.bronze_schema", "regulatory_raw")

# -- Source connection parameters (externalize secrets via Databricks Secrets) -
# Core banking CDC
CDC_SOURCE_TYPE = spark.conf.get("ingestion.cdc.source_type", "postgresql")
CDC_JDBC_SECRET_SCOPE = spark.conf.get("ingestion.cdc.secret_scope", "regulatory-cdc")
CDC_JDBC_SECRET_KEY = spark.conf.get("ingestion.cdc.secret_key", "jdbc-connection-string")
CDC_SCHEMA = spark.conf.get("ingestion.cdc.source_schema", "core_banking")
CDC_TABLES = spark.conf.get(
    "ingestion.cdc.tables",
    "accounts,customers,transactions,loans,deposits,collateral,guarantees",
).split(",")

# Kafka streaming
KAFKA_BOOTSTRAP = spark.conf.get("ingestion.kafka.bootstrap_servers", "kafka-cluster:9092")
KAFKA_TOPICS = spark.conf.get(
    "ingestion.kafka.topics",
    "market_risk.positions,market_risk.trades,market_risk.valuations",
).split(",")
KAFKA_SECRET_SCOPE = spark.conf.get("ingestion.kafka.secret_scope", "regulatory-kafka")

# Reference data API
REF_DATA_API_BASE = spark.conf.get(
    "ingestion.ref_data.api_base_url",
    "https://refdata.internal.bank/api/v2",
)
REF_DATA_ENDPOINTS = spark.conf.get(
    "ingestion.ref_data.endpoints",
    "counterparties,instruments,currencies,rating_agencies,country_risk",
).split(",")
REF_DATA_SECRET_SCOPE = spark.conf.get("ingestion.ref_data.secret_scope", "regulatory-refdata")

# Entity hierarchy batch files
ENTITY_HIERARCHY_PATH = spark.conf.get(
    "ingestion.entity_hierarchy.path",
    "s3://regulatory-data-lake/entity_hierarchy/",
)
ENTITY_HIERARCHY_FORMAT = spark.conf.get("ingestion.entity_hierarchy.format", "csv")

# Third-party data providers
THIRD_PARTY_PATH = spark.conf.get(
    "ingestion.third_party.path",
    "s3://regulatory-data-lake/third_party/",
)

# -- PII detection patterns (DORA Art. 10) ------------------------------------
PII_PATTERNS = {
    "SSN":          r"\b\d{3}-\d{2}-\d{4}\b",
    "EMAIL":        r"\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Z|a-z]{2,}\b",
    "PHONE":        r"\b\+?1?\s*\(?[2-9]\d{2}\)?[\s.-]?\d{3}[\s.-]?\d{4}\b",
    "IBAN":         r"\b[A-Z]{2}\d{2}[A-Z0-9]{4,30}\b",
    "CREDIT_CARD":  r"\b(?:4[0-9]{12}(?:[0-9]{3})?|5[1-5][0-9]{14}|3[47][0-9]{13})\b",
    "PASSPORT":     r"\b[A-Z]{1,2}[0-9]{6,9}\b",
}

# Standard regulatory table properties applied to ALL Bronze tables
BRONZE_TABLE_PROPERTIES = {
    "quality": "bronze",
    "pipelines.autoOptimize.managed": "true",
    "delta.enableChangeDataFeed": "true",
    "delta.deletedFileRetentionDuration": "2555 days",  # 7 years
    "delta.logRetentionDuration": "2555 days",
    "regulatory.framework": "BCBS_239",
    "regulatory.tier": "BRONZE",
    "regulatory.retention_years": "7",
    "regulatory.classification": "CONFIDENTIAL",
    "pipelines.reset.allowed": "false",
}


# ---------------------------------------------------------------------------
# Helper: Ingestion metadata columns
# ---------------------------------------------------------------------------
def _add_ingestion_metadata(df, source_system, source_table):
    """
    Add standard ingestion metadata columns to every Bronze table.
    BCBS 239 Principle 1 (Governance): full provenance tracking.
    """
    return (
        df
        .withColumn("_ingestion_ts", F.current_timestamp())
        .withColumn("_source_system", F.lit(source_system))
        .withColumn("_source_table", F.lit(source_table))
        .withColumn("_pipeline_id", F.lit(spark.conf.get("pipelines.id", "unknown")))
        .withColumn("_batch_id", F.lit(spark.conf.get("pipelines.batchId", "unknown")))
        .withColumn("_file_path", F.input_file_name())
    )


def _add_pii_flags(df, columns_to_scan):
    """
    Scan specified columns for PII patterns and flag rows.
    DORA Art. 10: Automated PII detection at ingestion boundary.

    Creates a map column `_pii_detected` with matched pattern names,
    and a boolean `_contains_pii` flag.
    """
    pii_conditions = []
    for col_name in columns_to_scan:
        if col_name in df.columns:
            for pattern_name, regex in PII_PATTERNS.items():
                pii_conditions.append(
                    F.when(
                        F.col(col_name).rlike(regex),
                        F.lit(f"{col_name}:{pattern_name}"),
                    )
                )

    if pii_conditions:
        df = df.withColumn(
            "_pii_detected",
            F.array_compact(F.array(*pii_conditions)),
        ).withColumn(
            "_contains_pii",
            F.size("_pii_detected") > 0,
        )
    else:
        df = df.withColumn("_pii_detected", F.array().cast("array<string>"))
        df = df.withColumn("_contains_pii", F.lit(False))

    return df


# ============================================================================
# SOURCE 1: Core Banking CDC (PostgreSQL/Oracle) via Lakeflow Connect
# ============================================================================
# MAGIC %md
# MAGIC ## Source 1: Core Banking CDC
# MAGIC Change Data Capture from the core banking system (PostgreSQL or Oracle).
# MAGIC Uses Lakeflow Connect for managed CDC replication into Bronze Delta tables.
# MAGIC Each source table maps to a Bronze table with schema enforcement.

# COMMAND ----------

# -- Core Banking: Accounts ---------------------------------------------------

_ACCOUNTS_SCHEMA = StructType([
    StructField("account_id", StringType(), False),
    StructField("customer_id", StringType(), False),
    StructField("entity_id", StringType(), False),
    StructField("account_type", StringType(), True),
    StructField("product_code", StringType(), True),
    StructField("currency", StringType(), True),
    StructField("balance", DecimalType(18, 2), True),
    StructField("credit_limit", DecimalType(18, 2), True),
    StructField("interest_rate", DoubleType(), True),
    StructField("open_date", DateType(), True),
    StructField("maturity_date", DateType(), True),
    StructField("status", StringType(), True),
    StructField("branch_code", StringType(), True),
    StructField("last_updated", TimestampType(), True),
    StructField("_cdc_operation", StringType(), True),     # I/U/D
    StructField("_cdc_timestamp", TimestampType(), True),
])


@dlt.table(
    name="bronze_core_banking_accounts",
    comment=(
        "BCBS 239 Bronze -- Core banking accounts ingested via CDC. "
        "Source: PostgreSQL/Oracle core banking system. "
        "Schema enforced at ingestion; PII flagged automatically."
    ),
    table_properties={
        **BRONZE_TABLE_PROPERTIES,
        "regulatory.source_system": "CORE_BANKING",
        "regulatory.source_table": "accounts",
        "regulatory.cdc_enabled": "true",
        "regulatory.pii_scan": "true",
    },
)
@dlt.expect_all_or_drop({
    "valid_account_id":  "account_id IS NOT NULL",
    "valid_customer_id": "customer_id IS NOT NULL",
    "valid_entity_id":   "entity_id IS NOT NULL",
})
def bronze_core_banking_accounts():
    """
    Ingest accounts table from core banking via Lakeflow Connect CDC.

    In production, replace the read path with Lakeflow Connect configuration:
        dlt.read_stream("lakeflow_connect_source.core_banking.accounts")

    The cloudFiles approach below serves as a compatible alternative for
    environments where Lakeflow Connect is not yet configured.
    """
    raw = (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.inferColumnTypes", "false")
        .option("cloudFiles.schemaLocation",
                f"{ENTITY_HIERARCHY_PATH}/_schemas/accounts")
        .schema(_ACCOUNTS_SCHEMA)
        .load(f"{ENTITY_HIERARCHY_PATH}/cdc/accounts/")
    )

    raw = _add_ingestion_metadata(raw, "CORE_BANKING", "accounts")
    raw = _add_pii_flags(raw, ["customer_id", "account_id"])

    return raw


# -- Core Banking: Customers --------------------------------------------------

_CUSTOMERS_SCHEMA = StructType([
    StructField("customer_id", StringType(), False),
    StructField("customer_type", StringType(), True),      # RETAIL/CORPORATE/FINANCIAL
    StructField("legal_name", StringType(), True),
    StructField("country_of_domicile", StringType(), True),
    StructField("lei", StringType(), True),                # Legal Entity Identifier
    StructField("tax_id", StringType(), True),
    StructField("email", StringType(), True),
    StructField("phone", StringType(), True),
    StructField("external_rating", StringType(), True),
    StructField("internal_rating", StringType(), True),
    StructField("pd_estimate", DoubleType(), True),        # Probability of Default
    StructField("lgd_estimate", DoubleType(), True),       # Loss Given Default
    StructField("kyc_status", StringType(), True),
    StructField("kyc_last_review", DateType(), True),
    StructField("is_pep", BooleanType(), True),            # Politically Exposed Person
    StructField("onboarding_date", DateType(), True),
    StructField("last_updated", TimestampType(), True),
    StructField("_cdc_operation", StringType(), True),
    StructField("_cdc_timestamp", TimestampType(), True),
])


@dlt.table(
    name="bronze_core_banking_customers",
    comment=(
        "BCBS 239 Bronze -- Core banking customers via CDC. "
        "Contains PII fields (tax_id, email, phone) flagged for DORA compliance."
    ),
    table_properties={
        **BRONZE_TABLE_PROPERTIES,
        "regulatory.source_system": "CORE_BANKING",
        "regulatory.source_table": "customers",
        "regulatory.cdc_enabled": "true",
        "regulatory.pii_scan": "true",
        "regulatory.classification": "HIGHLY_CONFIDENTIAL",
    },
)
@dlt.expect_all_or_drop({
    "valid_customer_id": "customer_id IS NOT NULL",
})
def bronze_core_banking_customers():
    """Ingest customers from core banking CDC."""
    raw = (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.inferColumnTypes", "false")
        .option("cloudFiles.schemaLocation",
                f"{ENTITY_HIERARCHY_PATH}/_schemas/customers")
        .schema(_CUSTOMERS_SCHEMA)
        .load(f"{ENTITY_HIERARCHY_PATH}/cdc/customers/")
    )

    raw = _add_ingestion_metadata(raw, "CORE_BANKING", "customers")
    raw = _add_pii_flags(raw, ["tax_id", "email", "phone", "legal_name"])

    return raw


# -- Core Banking: Loans (Credit Exposures) ------------------------------------

_LOANS_SCHEMA = StructType([
    StructField("loan_id", StringType(), False),
    StructField("account_id", StringType(), False),
    StructField("customer_id", StringType(), False),
    StructField("entity_id", StringType(), False),
    StructField("loan_type", StringType(), True),
    StructField("exposure_class", StringType(), True),
    StructField("currency", StringType(), True),
    StructField("principal_amount", DecimalType(18, 2), True),
    StructField("outstanding_balance", DecimalType(18, 2), True),
    StructField("undrawn_commitment", DecimalType(18, 2), True),
    StructField("interest_rate", DoubleType(), True),
    StructField("origination_date", DateType(), True),
    StructField("maturity_date", DateType(), True),
    StructField("next_repricing_date", DateType(), True),
    StructField("collateral_type", StringType(), True),
    StructField("collateral_value", DecimalType(18, 2), True),
    StructField("provision_amount", DecimalType(18, 2), True),
    StructField("days_past_due", IntegerType(), True),
    StructField("is_defaulted", BooleanType(), True),
    StructField("is_intercompany", BooleanType(), True),
    StructField("counterparty_entity_id", StringType(), True),
    StructField("last_updated", TimestampType(), True),
    StructField("_cdc_operation", StringType(), True),
    StructField("_cdc_timestamp", TimestampType(), True),
])


@dlt.table(
    name="bronze_core_banking_loans",
    comment=(
        "BCBS 239 Bronze -- Loan book from core banking CDC. "
        "Primary source for credit risk exposure calculations."
    ),
    table_properties={
        **BRONZE_TABLE_PROPERTIES,
        "regulatory.source_system": "CORE_BANKING",
        "regulatory.source_table": "loans",
        "regulatory.cdc_enabled": "true",
        "regulatory.data_domain": "credit_risk",
    },
)
@dlt.expect_all_or_drop({
    "valid_loan_id":     "loan_id IS NOT NULL",
    "valid_customer_id": "customer_id IS NOT NULL",
    "valid_entity_id":   "entity_id IS NOT NULL",
})
def bronze_core_banking_loans():
    """Ingest loans from core banking CDC."""
    raw = (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.inferColumnTypes", "false")
        .option("cloudFiles.schemaLocation",
                f"{ENTITY_HIERARCHY_PATH}/_schemas/loans")
        .schema(_LOANS_SCHEMA)
        .load(f"{ENTITY_HIERARCHY_PATH}/cdc/loans/")
    )

    raw = _add_ingestion_metadata(raw, "CORE_BANKING", "loans")
    raw = _add_pii_flags(raw, ["customer_id"])

    return raw


# ============================================================================
# SOURCE 2: Market Risk Kafka Streams
# ============================================================================
# MAGIC %md
# MAGIC ## Source 2: Market Risk Kafka Streams
# MAGIC Real-time position, trade, and valuation data from the market risk platform.

# COMMAND ----------

_MR_POSITIONS_SCHEMA = StructType([
    StructField("position_id", StringType(), False),
    StructField("entity_id", StringType(), False),
    StructField("book_id", StringType(), True),
    StructField("desk_id", StringType(), True),
    StructField("instrument_id", StringType(), True),
    StructField("instrument_type", StringType(), True),
    StructField("risk_class", StringType(), True),
    StructField("bucket", StringType(), True),
    StructField("quantity", DoubleType(), True),
    StructField("notional", DoubleType(), True),
    StructField("market_value", DoubleType(), True),
    StructField("currency", StringType(), True),
    StructField("delta", DoubleType(), True),
    StructField("gamma", DoubleType(), True),
    StructField("vega", DoubleType(), True),
    StructField("theta", DoubleType(), True),
    StructField("rho", DoubleType(), True),
    StructField("var_1d_99", DoubleType(), True),
    StructField("svar_1d_99", DoubleType(), True),
    StructField("event_timestamp", TimestampType(), True),
])


@dlt.table(
    name="bronze_market_risk_positions",
    comment=(
        "BCBS 239 Bronze -- Market risk positions from Kafka stream. "
        "Near-real-time position snapshots with Greeks and VaR."
    ),
    table_properties={
        **BRONZE_TABLE_PROPERTIES,
        "regulatory.source_system": "MARKET_RISK_PLATFORM",
        "regulatory.source_topic": "market_risk.positions",
        "regulatory.streaming": "true",
        "regulatory.data_domain": "market_risk",
    },
)
@dlt.expect_all_or_drop({
    "valid_position_id": "position_id IS NOT NULL",
    "valid_entity_id":   "entity_id IS NOT NULL",
})
def bronze_market_risk_positions():
    """
    Ingest market risk positions from Kafka.

    Uses Spark Structured Streaming with Kafka source.
    Schema is enforced via from_json parsing of the value payload.
    """
    raw = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", "market_risk.positions")
        .option("startingOffsets", "latest")
        .option("kafka.security.protocol", "SASL_SSL")
        .option("kafka.sasl.mechanism", "PLAIN")
        .option("kafka.sasl.jaas.config",
                f'org.apache.kafka.common.security.plain.PlainLoginModule required '
                f'username="${{secrets/{KAFKA_SECRET_SCOPE}/username}}" '
                f'password="${{secrets/{KAFKA_SECRET_SCOPE}/password}}";')
        .option("maxOffsetsPerTrigger", "100000")
        .load()
    )

    # Parse JSON payload with schema enforcement
    parsed = (
        raw
        .selectExpr("CAST(key AS STRING) AS kafka_key",
                     "CAST(value AS STRING) AS kafka_value",
                     "topic", "partition", "offset", "timestamp AS kafka_timestamp")
        .withColumn("parsed", F.from_json(F.col("kafka_value"), _MR_POSITIONS_SCHEMA))
        .select("kafka_key", "kafka_timestamp", "topic", "partition", "offset",
                "parsed.*")
    )

    parsed = _add_ingestion_metadata(parsed, "MARKET_RISK_PLATFORM", "positions")

    return parsed


@dlt.table(
    name="bronze_market_risk_trades",
    comment=(
        "BCBS 239 Bronze -- Market risk trades from Kafka stream. "
        "Trade lifecycle events for position reconciliation."
    ),
    table_properties={
        **BRONZE_TABLE_PROPERTIES,
        "regulatory.source_system": "MARKET_RISK_PLATFORM",
        "regulatory.source_topic": "market_risk.trades",
        "regulatory.streaming": "true",
        "regulatory.data_domain": "market_risk",
    },
)
def bronze_market_risk_trades():
    """Ingest trade events from Kafka topic."""
    raw = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", "market_risk.trades")
        .option("startingOffsets", "latest")
        .option("kafka.security.protocol", "SASL_SSL")
        .option("kafka.sasl.mechanism", "PLAIN")
        .option("kafka.sasl.jaas.config",
                f'org.apache.kafka.common.security.plain.PlainLoginModule required '
                f'username="${{secrets/{KAFKA_SECRET_SCOPE}/username}}" '
                f'password="${{secrets/{KAFKA_SECRET_SCOPE}/password}}";')
        .option("maxOffsetsPerTrigger", "50000")
        .load()
    )

    # Parse with flexible schema (trade events vary by instrument type)
    parsed = (
        raw
        .selectExpr("CAST(key AS STRING) AS kafka_key",
                     "CAST(value AS STRING) AS kafka_value",
                     "topic", "partition", "offset", "timestamp AS kafka_timestamp")
        .withColumn("trade_data", F.from_json(F.col("kafka_value"), MapType(StringType(), StringType())))
        .withColumn("trade_id", F.col("trade_data").getItem("trade_id"))
        .withColumn("entity_id", F.col("trade_data").getItem("entity_id"))
        .withColumn("instrument_id", F.col("trade_data").getItem("instrument_id"))
        .withColumn("trade_type", F.col("trade_data").getItem("trade_type"))
        .withColumn("trade_status", F.col("trade_data").getItem("trade_status"))
    )

    parsed = _add_ingestion_metadata(parsed, "MARKET_RISK_PLATFORM", "trades")

    return parsed


@dlt.table(
    name="bronze_market_risk_valuations",
    comment=(
        "BCBS 239 Bronze -- Market risk valuations from Kafka stream. "
        "Mark-to-market and mark-to-model valuations for P&L attribution."
    ),
    table_properties={
        **BRONZE_TABLE_PROPERTIES,
        "regulatory.source_system": "MARKET_RISK_PLATFORM",
        "regulatory.source_topic": "market_risk.valuations",
        "regulatory.streaming": "true",
        "regulatory.data_domain": "market_risk",
    },
)
def bronze_market_risk_valuations():
    """Ingest valuation events from Kafka topic."""
    raw = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", "market_risk.valuations")
        .option("startingOffsets", "latest")
        .option("kafka.security.protocol", "SASL_SSL")
        .option("kafka.sasl.mechanism", "PLAIN")
        .option("kafka.sasl.jaas.config",
                f'org.apache.kafka.common.security.plain.PlainLoginModule required '
                f'username="${{secrets/{KAFKA_SECRET_SCOPE}/username}}" '
                f'password="${{secrets/{KAFKA_SECRET_SCOPE}/password}}";')
        .option("maxOffsetsPerTrigger", "50000")
        .load()
    )

    parsed = (
        raw
        .selectExpr("CAST(key AS STRING) AS kafka_key",
                     "CAST(value AS STRING) AS kafka_value",
                     "topic", "partition", "offset", "timestamp AS kafka_timestamp")
        .withColumn("valuation_data",
                     F.from_json(F.col("kafka_value"), MapType(StringType(), StringType())))
        .withColumn("position_id", F.col("valuation_data").getItem("position_id"))
        .withColumn("entity_id", F.col("valuation_data").getItem("entity_id"))
        .withColumn("valuation_method", F.col("valuation_data").getItem("valuation_method"))
        .withColumn("market_value", F.col("valuation_data").getItem("market_value").cast("double"))
    )

    parsed = _add_ingestion_metadata(parsed, "MARKET_RISK_PLATFORM", "valuations")

    return parsed


# ============================================================================
# SOURCE 3: Reference Data REST API
# ============================================================================
# MAGIC %md
# MAGIC ## Source 3: Reference Data REST API
# MAGIC Counterparty, instrument, and rating reference data loaded via batch API calls.
# MAGIC Ingested on a scheduled basis (typically daily) into Bronze tables.

# COMMAND ----------

@dlt.table(
    name="bronze_ref_counterparties",
    comment=(
        "BCBS 239 Bronze -- Counterparty reference data from internal API. "
        "Includes LEI, ratings, sector classification, and country of risk."
    ),
    table_properties={
        **BRONZE_TABLE_PROPERTIES,
        "regulatory.source_system": "REFERENCE_DATA_API",
        "regulatory.source_endpoint": "counterparties",
        "regulatory.data_domain": "reference",
    },
)
@dlt.expect_all_or_drop({
    "valid_counterparty_id": "counterparty_id IS NOT NULL",
})
def bronze_ref_counterparties():
    """
    Ingest counterparty reference data from REST API.

    In production, this would use a custom Spark data source or a preceding
    ingestion job that fetches from the API and lands files in cloud storage.
    The cloudFiles reader below picks up the landed JSON files.
    """
    raw = (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("cloudFiles.schemaLocation",
                f"{ENTITY_HIERARCHY_PATH}/_schemas/counterparties")
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .load(f"{THIRD_PARTY_PATH}/ref_data/counterparties/")
    )

    raw = _add_ingestion_metadata(raw, "REFERENCE_DATA_API", "counterparties")
    raw = _add_pii_flags(raw, ["tax_id", "email", "contact_name"])

    return raw


@dlt.table(
    name="bronze_ref_instruments",
    comment=(
        "BCBS 239 Bronze -- Financial instrument reference data. "
        "ISIN, instrument type, currency, maturity, and FRTB classification."
    ),
    table_properties={
        **BRONZE_TABLE_PROPERTIES,
        "regulatory.source_system": "REFERENCE_DATA_API",
        "regulatory.source_endpoint": "instruments",
        "regulatory.data_domain": "reference",
    },
)
def bronze_ref_instruments():
    """Ingest instrument reference data (landed from REST API)."""
    raw = (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("cloudFiles.schemaLocation",
                f"{ENTITY_HIERARCHY_PATH}/_schemas/instruments")
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .load(f"{THIRD_PARTY_PATH}/ref_data/instruments/")
    )

    raw = _add_ingestion_metadata(raw, "REFERENCE_DATA_API", "instruments")

    return raw


@dlt.table(
    name="bronze_ref_currencies",
    comment="BCBS 239 Bronze -- Currency and FX rate reference data.",
    table_properties={
        **BRONZE_TABLE_PROPERTIES,
        "regulatory.source_system": "REFERENCE_DATA_API",
        "regulatory.source_endpoint": "currencies",
        "regulatory.data_domain": "reference",
    },
)
def bronze_ref_currencies():
    """Ingest currency / FX rate reference data."""
    raw = (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("cloudFiles.schemaLocation",
                f"{ENTITY_HIERARCHY_PATH}/_schemas/currencies")
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .load(f"{THIRD_PARTY_PATH}/ref_data/currencies/")
    )

    raw = _add_ingestion_metadata(raw, "REFERENCE_DATA_API", "currencies")

    return raw


@dlt.table(
    name="bronze_ref_rating_agencies",
    comment=(
        "BCBS 239 Bronze -- Rating agency scale mappings. "
        "Maps agency-specific ratings to standardized scale for risk weight assignment."
    ),
    table_properties={
        **BRONZE_TABLE_PROPERTIES,
        "regulatory.source_system": "REFERENCE_DATA_API",
        "regulatory.source_endpoint": "rating_agencies",
        "regulatory.data_domain": "reference",
    },
)
def bronze_ref_rating_agencies():
    """Ingest rating agency scale reference data."""
    raw = (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("cloudFiles.schemaLocation",
                f"{ENTITY_HIERARCHY_PATH}/_schemas/rating_agencies")
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .load(f"{THIRD_PARTY_PATH}/ref_data/rating_agencies/")
    )

    raw = _add_ingestion_metadata(raw, "REFERENCE_DATA_API", "rating_agencies")

    return raw


@dlt.table(
    name="bronze_ref_country_risk",
    comment="BCBS 239 Bronze -- Country risk classifications and sovereign ratings.",
    table_properties={
        **BRONZE_TABLE_PROPERTIES,
        "regulatory.source_system": "REFERENCE_DATA_API",
        "regulatory.source_endpoint": "country_risk",
        "regulatory.data_domain": "reference",
    },
)
def bronze_ref_country_risk():
    """Ingest country risk classification data."""
    raw = (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("cloudFiles.schemaLocation",
                f"{ENTITY_HIERARCHY_PATH}/_schemas/country_risk")
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .load(f"{THIRD_PARTY_PATH}/ref_data/country_risk/")
    )

    raw = _add_ingestion_metadata(raw, "REFERENCE_DATA_API", "country_risk")

    return raw


# ============================================================================
# SOURCE 4: Entity Hierarchy Batch Files (S3/ADLS)
# ============================================================================
# MAGIC %md
# MAGIC ## Source 4: Entity Hierarchy Batch Files
# MAGIC Legal entity structure, consolidation perimeter, and ownership hierarchy.
# MAGIC Critical for BCBS 239 Principle 4 (Completeness) -- consolidated reporting.

# COMMAND ----------

_ENTITY_HIERARCHY_SCHEMA = StructType([
    StructField("entity_id", StringType(), False),
    StructField("entity_name", StringType(), True),
    StructField("lei", StringType(), True),
    StructField("parent_entity_id", StringType(), True),
    StructField("ultimate_parent_id", StringType(), True),
    StructField("ownership_pct", DoubleType(), True),
    StructField("consolidation_method", StringType(), True),  # FULL/PROPORTIONAL/EQUITY
    StructField("in_consolidation_scope", BooleanType(), True),
    StructField("entity_type", StringType(), True),           # BANK/INSURER/SPV/HOLDING
    StructField("country_of_incorporation", StringType(), True),
    StructField("regulatory_jurisdiction", StringType(), True),
    StructField("functional_currency", StringType(), True),
    StructField("is_significant_subsidiary", BooleanType(), True),
    StructField("effective_date", DateType(), True),
    StructField("end_date", DateType(), True),
])


@dlt.table(
    name="bronze_entity_hierarchy",
    comment=(
        "BCBS 239 Bronze -- Legal entity hierarchy and consolidation perimeter. "
        "Source: Batch files from corporate treasury / finance. "
        "Used for intragroup elimination and consolidated reporting."
    ),
    table_properties={
        **BRONZE_TABLE_PROPERTIES,
        "regulatory.source_system": "ENTITY_MANAGEMENT",
        "regulatory.source_format": "CSV",
        "regulatory.data_domain": "reference",
        "regulatory.criticality": "HIGH",
    },
)
@dlt.expect_all_or_drop({
    "valid_entity_id":    "entity_id IS NOT NULL",
    "valid_entity_name":  "entity_name IS NOT NULL",
    "valid_ownership":    "ownership_pct IS NULL OR (ownership_pct >= 0 AND ownership_pct <= 100)",
})
def bronze_entity_hierarchy():
    """
    Ingest entity hierarchy from batch files (CSV/Parquet on S3/ADLS).
    Auto Loader handles file discovery, schema enforcement, and exactly-once.
    """
    raw = (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", ENTITY_HIERARCHY_FORMAT)
        .option("cloudFiles.inferColumnTypes", "false")
        .option("cloudFiles.schemaLocation",
                f"{ENTITY_HIERARCHY_PATH}/_schemas/entity_hierarchy")
        .schema(_ENTITY_HIERARCHY_SCHEMA)
        .load(f"{ENTITY_HIERARCHY_PATH}/entity_hierarchy/")
    )

    raw = _add_ingestion_metadata(raw, "ENTITY_MANAGEMENT", "entity_hierarchy")

    return raw


@dlt.table(
    name="bronze_consolidation_perimeter",
    comment=(
        "BCBS 239 Bronze -- Consolidation perimeter definition. "
        "Derived view of entities in scope for group-level regulatory reporting."
    ),
    table_properties={
        **BRONZE_TABLE_PROPERTIES,
        "regulatory.source_system": "ENTITY_MANAGEMENT",
        "regulatory.data_domain": "reference",
    },
)
def bronze_consolidation_perimeter():
    """
    Filter entity hierarchy to entities within the consolidation scope.
    This provides the perimeter for intragroup elimination logic.
    """
    hierarchy = dlt.read("bronze_entity_hierarchy")

    perimeter = (
        hierarchy
        .filter(F.col("in_consolidation_scope") == True)
        .filter(
            F.col("end_date").isNull()
            | (F.col("end_date") >= F.current_date())
        )
        .select(
            "entity_id",
            "entity_name",
            "lei",
            "parent_entity_id",
            "ultimate_parent_id",
            "ownership_pct",
            "consolidation_method",
            "entity_type",
            "country_of_incorporation",
            "regulatory_jurisdiction",
            "functional_currency",
            "is_significant_subsidiary",
            "effective_date",
        )
    )

    perimeter = _add_ingestion_metadata(perimeter, "ENTITY_MANAGEMENT", "consolidation_perimeter")

    return perimeter


# ============================================================================
# SOURCE 5: Third-Party Data Providers
# ============================================================================
# MAGIC %md
# MAGIC ## Source 5: Third-Party Data Providers
# MAGIC External credit ratings, market data, economic indicators, and benchmark rates.
# MAGIC Critical for risk weight assignment and stress scenario calibration.

# COMMAND ----------

@dlt.table(
    name="bronze_external_ratings",
    comment=(
        "BCBS 239 Bronze -- External credit ratings from rating agencies. "
        "Source: S&P, Moody's, Fitch data feeds. "
        "Used for Basel III Standardized Approach risk weight mapping."
    ),
    table_properties={
        **BRONZE_TABLE_PROPERTIES,
        "regulatory.source_system": "RATING_AGENCIES",
        "regulatory.data_domain": "credit_risk",
        "regulatory.third_party": "true",
    },
)
@dlt.expect_all_or_drop({
    "valid_rated_entity": "rated_entity_id IS NOT NULL",
    "valid_agency":       "rating_agency IS NOT NULL",
    "valid_rating":       "rating IS NOT NULL",
})
def bronze_external_ratings():
    """Ingest external credit ratings from third-party data feeds."""
    raw = (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("cloudFiles.schemaLocation",
                f"{THIRD_PARTY_PATH}/_schemas/external_ratings")
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .load(f"{THIRD_PARTY_PATH}/ratings/")
    )

    raw = _add_ingestion_metadata(raw, "RATING_AGENCIES", "external_ratings")

    return raw


@dlt.table(
    name="bronze_market_data",
    comment=(
        "BCBS 239 Bronze -- Market data from third-party providers. "
        "Prices, yields, volatilities, and benchmark rates. "
        "Used for mark-to-market valuations and VaR calculation."
    ),
    table_properties={
        **BRONZE_TABLE_PROPERTIES,
        "regulatory.source_system": "MARKET_DATA_PROVIDER",
        "regulatory.data_domain": "market_risk",
        "regulatory.third_party": "true",
    },
)
def bronze_market_data():
    """Ingest market data (prices, yields, vols) from third-party providers."""
    raw = (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "parquet")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("cloudFiles.schemaLocation",
                f"{THIRD_PARTY_PATH}/_schemas/market_data")
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .load(f"{THIRD_PARTY_PATH}/market_data/")
    )

    raw = _add_ingestion_metadata(raw, "MARKET_DATA_PROVIDER", "market_data")

    return raw


@dlt.table(
    name="bronze_economic_indicators",
    comment=(
        "BCBS 239 Bronze -- Macroeconomic indicators and stress scenario data. "
        "GDP, unemployment, CPI, interest rates from central banks and stat agencies. "
        "Used for stress testing and countercyclical buffer calibration."
    ),
    table_properties={
        **BRONZE_TABLE_PROPERTIES,
        "regulatory.source_system": "ECONOMIC_DATA_PROVIDER",
        "regulatory.data_domain": "stress_testing",
        "regulatory.third_party": "true",
    },
)
def bronze_economic_indicators():
    """Ingest macroeconomic indicator data for stress testing."""
    raw = (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("header", "true")
        .option("cloudFiles.schemaLocation",
                f"{THIRD_PARTY_PATH}/_schemas/economic_indicators")
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .load(f"{THIRD_PARTY_PATH}/economic_indicators/")
    )

    raw = _add_ingestion_metadata(raw, "ECONOMIC_DATA_PROVIDER", "economic_indicators")

    return raw
