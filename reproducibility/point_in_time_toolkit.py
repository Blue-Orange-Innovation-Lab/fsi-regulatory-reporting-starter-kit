"""
Point-in-Time Reproducibility Toolkit
======================================
BCBS 239 Principle 13 (Timeliness) / Principle 11 (Reporting) / DORA Art. 11

Provides bit-for-bit reproducibility of any regulatory report submitted to
supervisors by leveraging Delta Lake time-travel, Unity Catalog lineage, and
an immutable report snapshot registry.

Key capabilities:
  - Reconstruct exact data snapshots via Delta TIMESTAMP AS OF / VERSION AS OF
  - Register every submitted report with the Delta versions of its source tables
  - Generate supervisor-ready evidence packages (lineage, DQ, queries)
  - Validate that a past report can be reproduced identically today
"""

from datetime import datetime, timezone
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from delta.tables import DeltaTable


# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------
SNAPSHOT_REGISTRY = "regulatory.audit.report_snapshot_registry"
DQ_RESULTS_TABLE = "regulatory.audit.dq_validation_results"
RECONCILIATION_LOG = "regulatory.audit.reconciliation_log"


# ---------------------------------------------------------------------------
# DDL: Report Snapshot Registry
# ---------------------------------------------------------------------------
REPORT_SNAPSHOT_REGISTRY_DDL = """
CREATE TABLE IF NOT EXISTS regulatory.audit.report_snapshot_registry (
  report_id             STRING        NOT NULL
    COMMENT 'Globally unique identifier for the submitted regulatory report.',
  report_name           STRING        NOT NULL
    COMMENT 'Human-readable report name (e.g., COREP_CRD_IV_2025Q2).',
  report_date           DATE          NOT NULL
    COMMENT 'Business date the report covers.',
  submission_timestamp  TIMESTAMP     NOT NULL
    COMMENT 'UTC timestamp when the report was submitted to the supervisor.',
  submitted_by          STRING        NOT NULL
    COMMENT 'Identity of the user or pipeline that submitted the report.',
  tables_used           ARRAY<STRUCT<
                          catalog: STRING,
                          schema_name: STRING,
                          table_name: STRING,
                          delta_version: BIGINT,
                          delta_timestamp: TIMESTAMP,
                          row_count: BIGINT,
                          checksum: STRING
                        >> NOT NULL
    COMMENT 'Snapshot of every source table: Delta version, timestamp, row count, and CRC checksum at report time.',
  report_query          STRING
    COMMENT 'The exact SQL or notebook reference used to generate the report.',
  report_checksum       STRING        NOT NULL
    COMMENT 'SHA-256 checksum of the final report output for bit-for-bit comparison.',
  report_row_count      BIGINT        NOT NULL
    COMMENT 'Row count of the final report output.',
  dq_validation_id      STRING
    COMMENT 'FK to the DQ validation run that certified data quality before submission.',
  lineage_snapshot      STRING
    COMMENT 'JSON-serialized Unity Catalog lineage graph at the time of submission.',
  regulatory_framework  STRING        NOT NULL  DEFAULT 'BCBS_239'
    COMMENT 'Applicable regulatory framework: BCBS_239, DORA, SR_11_7.',
  status                STRING        NOT NULL  DEFAULT 'SUBMITTED'
    COMMENT 'Lifecycle status: SUBMITTED, VALIDATED, RESUBMITTED, SUPERSEDED.'
)
USING DELTA
COMMENT 'Immutable registry of regulatory report submissions with full Delta version provenance. BCBS 239 Principle 13.'
TBLPROPERTIES (
  'delta.enableChangeDataFeed'        = 'true',
  'delta.logRetentionDuration'        = 'interval 2555 days',   -- 7 years
  'delta.deletedFileRetentionDuration'= 'interval 2555 days',   -- 7 years
  'regulatory.classification'         = 'AUDIT',
  'regulatory.retention_years'        = '7',
  'regulatory.framework'              = 'BCBS_239,DORA',
  'regulatory.principle'              = 'Principle_13_Timeliness'
)
PARTITIONED BY (report_date)
"""


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _get_spark() -> SparkSession:
    """Return the active SparkSession (Databricks runtime provides one)."""
    return SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()


def _compute_dataframe_checksum(df: DataFrame) -> str:
    """
    Compute a deterministic SHA-256 checksum over a DataFrame's contents.
    Rows are sorted by all columns to guarantee ordering independence.
    """
    from pyspark.sql import functions as F

    ordered_df = df.select(sorted(df.columns)).orderBy(sorted(df.columns))
    # Concatenate all columns into a single string per row, then hash
    concat_col = F.concat_ws("|", *[F.col(c).cast("string") for c in ordered_df.columns])
    row_hashes = ordered_df.select(F.sha2(concat_col, 256).alias("row_hash"))
    # XOR-fold would lose ordering; instead collect sorted hashes and hash the aggregate
    combined = row_hashes.orderBy("row_hash").select(
        F.sha2(F.concat_ws(",", F.collect_list("row_hash")), 256).alias("checksum")
    )
    return combined.first()["checksum"]


def _get_delta_version_info(table_name: str) -> dict:
    """Return current Delta version, timestamp, and row count for a table."""
    spark = _get_spark()
    history = spark.sql(f"DESCRIBE HISTORY {table_name} LIMIT 1").first()
    count = spark.table(table_name).count()
    return {
        "delta_version": history["version"],
        "delta_timestamp": history["timestamp"],
        "row_count": count,
    }


def _get_delta_version_at_timestamp(table_name: str, timestamp: datetime) -> dict:
    """Return the Delta version that was current at the given timestamp."""
    spark = _get_spark()
    ts_str = timestamp.strftime("%Y-%m-%d %H:%M:%S")
    history_df = spark.sql(
        f"DESCRIBE HISTORY {table_name}"
    ).filter(f"timestamp <= '{ts_str}'").orderBy("version", ascending=False).limit(1)
    row = history_df.first()
    if row is None:
        raise ValueError(
            f"No Delta version found for {table_name} at or before {ts_str}"
        )
    return {
        "delta_version": row["version"],
        "delta_timestamp": row["timestamp"],
    }


# ---------------------------------------------------------------------------
# Core Functions
# ---------------------------------------------------------------------------

def reproduce_report(table_name: str, report_date: str) -> DataFrame:
    """
    Reconstruct the exact data snapshot for a table as it existed on report_date.

    Uses Delta Lake time-travel (TIMESTAMP AS OF) so the returned DataFrame
    contains the identical rows that were present when the regulatory report
    was generated.

    Parameters
    ----------
    table_name : str
        Fully qualified Unity Catalog table name (catalog.schema.table).
    report_date : str
        ISO-8601 date string (YYYY-MM-DD) or timestamp for the point-in-time
        snapshot.

    Returns
    -------
    DataFrame
        PySpark DataFrame reflecting the table state at report_date.

    Example
    -------
    >>> df = reproduce_report(
    ...     "regulatory.credit_risk.counterparty_exposures",
    ...     "2025-06-30"
    ... )
    """
    spark = _get_spark()
    return spark.sql(
        f"SELECT * FROM {table_name} TIMESTAMP AS OF '{report_date}'"
    )


def reproduce_report_by_version(table_name: str, delta_version: int) -> DataFrame:
    """
    Reconstruct data using an exact Delta version rather than timestamp.

    Preferred when the version is known from the report snapshot registry,
    as it is immune to clock-skew ambiguity.

    Parameters
    ----------
    table_name : str
        Fully qualified Unity Catalog table name.
    delta_version : int
        Delta table version number.

    Returns
    -------
    DataFrame
        PySpark DataFrame reflecting the table state at the given version.
    """
    spark = _get_spark()
    return spark.sql(
        f"SELECT * FROM {table_name} VERSION AS OF {delta_version}"
    )


def register_report_snapshot(
    report_id: str,
    report_name: str,
    report_date: str,
    tables_used: list[str],
    report_query: str,
    report_output: DataFrame,
    submitted_by: str | None = None,
    regulatory_framework: str = "BCBS_239",
    dq_validation_id: str | None = None,
) -> dict[str, Any]:
    """
    Record which Delta versions correspond to a submitted regulatory report.

    Captures the exact Delta version, timestamp, row count, and content
    checksum for every source table, plus a checksum of the final report
    output. This metadata is written to the report snapshot registry so the
    report can be reproduced identically in the future.

    Parameters
    ----------
    report_id : str
        Globally unique report identifier.
    report_name : str
        Human-readable name (e.g., 'COREP_CAPITAL_2025Q2').
    report_date : str
        Business date covered by the report (YYYY-MM-DD).
    tables_used : list[str]
        Fully qualified names of all source tables.
    report_query : str
        The SQL query or notebook path used to generate the report.
    report_output : DataFrame
        The final report DataFrame (used to compute checksum and row count).
    submitted_by : str, optional
        Identity of submitter; defaults to current_user().
    regulatory_framework : str
        Applicable framework: BCBS_239, DORA, SR_11_7.
    dq_validation_id : str, optional
        Reference to the DQ validation run that certified inputs.

    Returns
    -------
    dict
        The snapshot record that was written to the registry.
    """
    spark = _get_spark()

    if submitted_by is None:
        submitted_by = spark.sql("SELECT current_user()").first()[0]

    # Capture Delta version metadata for every source table
    table_snapshots = []
    for tbl in tables_used:
        parts = tbl.split(".")
        info = _get_delta_version_info(tbl)
        tbl_df = spark.table(tbl)
        checksum = _compute_dataframe_checksum(tbl_df)
        table_snapshots.append({
            "catalog": parts[0] if len(parts) >= 1 else "",
            "schema_name": parts[1] if len(parts) >= 2 else "",
            "table_name": parts[2] if len(parts) >= 3 else tbl,
            "delta_version": info["delta_version"],
            "delta_timestamp": info["delta_timestamp"],
            "row_count": info["row_count"],
            "checksum": checksum,
        })

    # Compute report output checksum
    report_checksum = _compute_dataframe_checksum(report_output)
    report_row_count = report_output.count()

    # Capture UC lineage (best-effort; requires lineage API access)
    lineage_snapshot = _capture_lineage_snapshot(tables_used)

    now = datetime.now(timezone.utc)

    record = {
        "report_id": report_id,
        "report_name": report_name,
        "report_date": report_date,
        "submission_timestamp": now.isoformat(),
        "submitted_by": submitted_by,
        "tables_used": table_snapshots,
        "report_query": report_query,
        "report_checksum": report_checksum,
        "report_row_count": report_row_count,
        "dq_validation_id": dq_validation_id,
        "lineage_snapshot": lineage_snapshot,
        "regulatory_framework": regulatory_framework,
        "status": "SUBMITTED",
    }

    # Write to registry
    from pyspark.sql import Row
    import json

    record_for_write = dict(record)
    record_for_write["lineage_snapshot"] = json.dumps(lineage_snapshot) if lineage_snapshot else None

    reg_df = spark.createDataFrame([Row(**record_for_write)])
    reg_df.write.format("delta").mode("append").saveAsTable(SNAPSHOT_REGISTRY)

    return record


def _capture_lineage_snapshot(tables_used: list[str]) -> dict | None:
    """
    Best-effort capture of Unity Catalog column-level lineage for the given
    tables. Returns a dict of table -> upstream lineage paths, or None if
    the lineage API is unavailable.
    """
    try:
        from databricks.sdk import WorkspaceClient

        w = WorkspaceClient()
        lineage_data = {}
        for tbl in tables_used:
            parts = tbl.split(".")
            if len(parts) == 3:
                table_info = w.tables.get(full_name=tbl)
                # Query column lineage via the lineage API
                try:
                    lineage = w.api_client.do(
                        "GET",
                        f"/api/2.0/lineage-tracking/table-lineage",
                        body={"table_name": tbl, "include_entity_lineage": True},
                    )
                    lineage_data[tbl] = lineage
                except Exception:
                    lineage_data[tbl] = {"status": "lineage_api_unavailable"}
        return lineage_data
    except Exception:
        return None


def generate_evidence_package(report_id: str) -> dict[str, Any]:
    """
    Produce a supervisor-submission evidence package for a regulatory report.

    Queries the report snapshot registry, Unity Catalog lineage, and Delta
    version history to assemble a comprehensive evidence dict containing:

    - All source tables with Delta versions and timestamps
    - Column-level lineage paths from source to report
    - DQ validation results at the point of submission
    - The exact query that generated the report
    - Report output checksum for integrity verification

    This package satisfies BCBS 239 Principle 13 (Timeliness) requirements
    for ad-hoc supervisor data requests and supervisory evidence.

    Parameters
    ----------
    report_id : str
        The report identifier to generate evidence for.

    Returns
    -------
    dict
        Evidence package containing all provenance and quality metadata.
    """
    spark = _get_spark()

    # Retrieve the snapshot record
    snapshot_df = spark.sql(f"""
        SELECT *
        FROM {SNAPSHOT_REGISTRY}
        WHERE report_id = '{report_id}'
        ORDER BY submission_timestamp DESC
        LIMIT 1
    """)

    if snapshot_df.count() == 0:
        raise ValueError(f"No snapshot found for report_id: {report_id}")

    snapshot = snapshot_df.first().asDict()

    # Build evidence package
    evidence = {
        "report_id": snapshot["report_id"],
        "report_name": snapshot["report_name"],
        "report_date": str(snapshot["report_date"]),
        "submission_timestamp": str(snapshot["submission_timestamp"]),
        "submitted_by": snapshot["submitted_by"],
        "regulatory_framework": snapshot["regulatory_framework"],
        "status": snapshot["status"],

        # Source table provenance
        "source_tables": [
            {
                "table": f"{t['catalog']}.{t['schema_name']}.{t['table_name']}",
                "delta_version": t["delta_version"],
                "delta_timestamp": str(t["delta_timestamp"]),
                "row_count": t["row_count"],
                "checksum": t["checksum"],
            }
            for t in snapshot["tables_used"]
        ],

        # Report generation metadata
        "report_query": snapshot["report_query"],
        "report_checksum": snapshot["report_checksum"],
        "report_row_count": snapshot["report_row_count"],

        # Column lineage (from stored snapshot)
        "column_lineage": _parse_lineage_snapshot(snapshot.get("lineage_snapshot")),

        # DQ validation results at submission time
        "dq_validation": _retrieve_dq_results(snapshot.get("dq_validation_id")),

        # Delta history for each source table
        "delta_history": _retrieve_delta_history(snapshot["tables_used"]),

        # Metadata
        "evidence_generated_at": datetime.now(timezone.utc).isoformat(),
        "evidence_generated_by": spark.sql("SELECT current_user()").first()[0],
    }

    return evidence


def _parse_lineage_snapshot(lineage_json: str | None) -> dict | None:
    """Parse the stored lineage JSON back into a dict."""
    if lineage_json is None:
        return None
    import json
    try:
        return json.loads(lineage_json)
    except (json.JSONDecodeError, TypeError):
        return None


def _retrieve_dq_results(dq_validation_id: str | None) -> dict | None:
    """Retrieve DQ validation results for the given validation run."""
    if dq_validation_id is None:
        return None
    spark = _get_spark()
    try:
        dq_df = spark.sql(f"""
            SELECT *
            FROM {DQ_RESULTS_TABLE}
            WHERE validation_id = '{dq_validation_id}'
        """)
        if dq_df.count() == 0:
            return {"validation_id": dq_validation_id, "status": "NOT_FOUND"}
        rows = [row.asDict() for row in dq_df.collect()]
        return {"validation_id": dq_validation_id, "results": rows}
    except Exception as e:
        return {"validation_id": dq_validation_id, "error": str(e)}


def _retrieve_delta_history(tables_used: list) -> list[dict]:
    """Retrieve Delta history entries for each source table at the stored version."""
    spark = _get_spark()
    history_entries = []
    for t in tables_used:
        fqn = f"{t['catalog']}.{t['schema_name']}.{t['table_name']}"
        version = t["delta_version"]
        try:
            hist = spark.sql(f"""
                SELECT version, timestamp, operation, operationParameters,
                       operationMetrics, userName
                FROM (DESCRIBE HISTORY {fqn})
                WHERE version = {version}
            """).first()
            if hist:
                history_entries.append({
                    "table": fqn,
                    "version": hist["version"],
                    "timestamp": str(hist["timestamp"]),
                    "operation": hist["operation"],
                    "operation_parameters": hist["operationParameters"],
                    "operation_metrics": hist["operationMetrics"],
                    "user": hist["userName"],
                })
        except Exception as e:
            history_entries.append({"table": fqn, "error": str(e)})
    return history_entries


def validate_reproducibility(report_id: str) -> dict[str, Any]:
    """
    Re-run a regulatory report from its stored Delta snapshots and compare
    the output with the original to confirm bit-for-bit reproducibility.

    This is the core BCBS 239 reproducibility control: it proves that the
    exact same data and query produce the exact same output, regardless of
    when the validation is performed.

    Parameters
    ----------
    report_id : str
        The report identifier to validate.

    Returns
    -------
    dict
        Validation result containing:
        - is_reproducible: bool
        - original_checksum: str
        - reproduced_checksum: str
        - original_row_count: int
        - reproduced_row_count: int
        - table_level_validation: list of per-table checks
        - validation_timestamp: str
    """
    spark = _get_spark()

    # Retrieve the snapshot record
    snapshot_df = spark.sql(f"""
        SELECT *
        FROM {SNAPSHOT_REGISTRY}
        WHERE report_id = '{report_id}'
        ORDER BY submission_timestamp DESC
        LIMIT 1
    """)

    if snapshot_df.count() == 0:
        raise ValueError(f"No snapshot found for report_id: {report_id}")

    snapshot = snapshot_df.first().asDict()

    # Validate each source table can be reproduced at the stored version
    table_validations = []
    all_tables_valid = True

    for t in snapshot["tables_used"]:
        fqn = f"{t['catalog']}.{t['schema_name']}.{t['table_name']}"
        stored_version = t["delta_version"]
        stored_checksum = t["checksum"]
        stored_row_count = t["row_count"]

        try:
            reproduced_df = reproduce_report_by_version(fqn, stored_version)
            reproduced_checksum = _compute_dataframe_checksum(reproduced_df)
            reproduced_count = reproduced_df.count()

            is_match = (
                reproduced_checksum == stored_checksum
                and reproduced_count == stored_row_count
            )
            if not is_match:
                all_tables_valid = False

            table_validations.append({
                "table": fqn,
                "delta_version": stored_version,
                "original_checksum": stored_checksum,
                "reproduced_checksum": reproduced_checksum,
                "original_row_count": stored_row_count,
                "reproduced_row_count": reproduced_count,
                "is_match": is_match,
            })
        except Exception as e:
            all_tables_valid = False
            table_validations.append({
                "table": fqn,
                "delta_version": stored_version,
                "error": str(e),
                "is_match": False,
            })

    # Re-run the report query using time-travelled source tables
    report_query = snapshot["report_query"]
    reproduced_report_checksum = None
    reproduced_report_row_count = None
    query_reproducible = False

    if report_query:
        try:
            # Replace table references with VERSION AS OF equivalents
            versioned_query = _inject_version_travel(
                report_query, snapshot["tables_used"]
            )
            reproduced_output = spark.sql(versioned_query)
            reproduced_report_checksum = _compute_dataframe_checksum(reproduced_output)
            reproduced_report_row_count = reproduced_output.count()
            query_reproducible = (
                reproduced_report_checksum == snapshot["report_checksum"]
                and reproduced_report_row_count == snapshot["report_row_count"]
            )
        except Exception as e:
            query_reproducible = False
            reproduced_report_checksum = f"ERROR: {e}"

    is_reproducible = all_tables_valid and query_reproducible

    result = {
        "report_id": report_id,
        "is_reproducible": is_reproducible,
        "original_checksum": snapshot["report_checksum"],
        "reproduced_checksum": reproduced_report_checksum,
        "original_row_count": snapshot["report_row_count"],
        "reproduced_row_count": reproduced_report_row_count,
        "table_level_validation": table_validations,
        "validation_timestamp": datetime.now(timezone.utc).isoformat(),
        "validated_by": spark.sql("SELECT current_user()").first()[0],
    }

    # Log the validation result back to the registry
    _log_validation_result(report_id, result)

    return result


def _inject_version_travel(query: str, tables_used: list) -> str:
    """
    Rewrite a SQL query to use VERSION AS OF for each source table.

    Replaces each fully-qualified table reference with a time-travel
    subquery using the stored Delta version.
    """
    modified = query
    for t in tables_used:
        fqn = f"{t['catalog']}.{t['schema_name']}.{t['table_name']}"
        version = t["delta_version"]
        # Replace bare table references with versioned reads
        # Handle both 'FROM table' and 'JOIN table' patterns
        import re
        pattern = re.compile(
            rf'(?<!\w){re.escape(fqn)}(?!\s+(TIMESTAMP|VERSION)\s+AS\s+OF)',
            re.IGNORECASE,
        )
        replacement = f"{fqn} VERSION AS OF {version}"
        modified = pattern.sub(replacement, modified)
    return modified


def _log_validation_result(report_id: str, result: dict) -> None:
    """Append validation outcome to the report snapshot registry as a status update."""
    spark = _get_spark()
    import json

    status = "VALIDATED" if result["is_reproducible"] else "VALIDATION_FAILED"
    spark.sql(f"""
        UPDATE {SNAPSHOT_REGISTRY}
        SET status = '{status}'
        WHERE report_id = '{report_id}'
    """)


def initialize_registry() -> None:
    """
    Create the report snapshot registry table and the audit schema if they
    do not already exist. Idempotent.
    """
    spark = _get_spark()
    spark.sql("CREATE CATALOG IF NOT EXISTS regulatory")
    spark.sql(
        "CREATE SCHEMA IF NOT EXISTS regulatory.audit "
        "COMMENT 'Audit and compliance tables for BCBS 239 / DORA / SR 11-7 regulatory reporting.'"
    )
    spark.sql(REPORT_SNAPSHOT_REGISTRY_DDL)
