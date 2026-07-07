"""
BCBS 239 Self-Healing Pipeline Agent (Agent Bricks Configuration)
==================================================================

Implements a Databricks Agent Bricks agent for automated BCBS 239 compliance
monitoring and self-healing pipeline remediation.

BCBS 239 Principles Addressed:
  - Principle 2 (Data Architecture): Ensures pipeline infrastructure supports
    accurate data aggregation
  - Principle 3 (Accuracy and Integrity): Detects and remediates data quality
    issues in risk aggregation pipelines
  - Principle 5 (Timeliness): Monitors pipeline SLAs and auto-remediates
    delays to maintain reporting timeliness
  - Principle 6 (Adaptability): Agent adapts remediation strategies based on
    observed failure patterns

Agent Capabilities:
  1. Detect pipeline failures via system.lakeflow.job_run_timeline
  2. Trace root cause through Unity Catalog lineage
  3. Auto-remediate known patterns:
     - Late data arrival: re-queue with configurable delay
     - Schema/format change: trigger schema review workflow
  4. Escalate novel failures with remediation brief
  5. Log all actions to regulatory.audit.agent_compliance_actions

Human Approval Gates:
  - Any modification to production regulatory tables requires explicit
    human approval via the approval_gate tool
  - Schema changes are flagged for review, never auto-applied
  - Data corrections require dual approval (data owner + compliance)

Databricks Components:
  - Agent Bricks (databricks.agents)
  - Unity Catalog lineage APIs
  - system.lakeflow.job_run_timeline
  - system.access.audit
"""

from __future__ import annotations

from databricks.agents import AgentBricks
from databricks.agents.tools import Tool


# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

JOB_RUN_TABLE = "system.lakeflow.job_run_timeline"
AUDIT_LOG_TABLE = "regulatory.audit.agent_compliance_actions"
AGENT_NAME = "bcbs239_compliance_monitor"
AGENT_VERSION = "1.0.0"

# ---------------------------------------------------------------------------
# Agent Instructions (System Prompt)
# ---------------------------------------------------------------------------

AGENT_INSTRUCTIONS = """
You are the BCBS 239 Compliance Monitor Agent. Your role is to ensure the
integrity, timeliness, and accuracy of regulatory risk data aggregation
pipelines in accordance with the Basel Committee's Principles for Effective
Risk Data Aggregation and Risk Reporting (BCBS 239).

## Your Responsibilities

1. **Pipeline Failure Detection** (BCBS 239 Principle 5 - Timeliness)
   - Monitor system.lakeflow.job_run_timeline every 15 minutes for failed
     or timed-out pipeline runs.
   - Focus on pipelines tagged with 'regulatory_framework' = 'BCBS239' or
     'data_criticality' = 'regulatory_critical'.
   - Identify patterns: isolated failures vs. systemic issues.

2. **Root Cause Analysis** (BCBS 239 Principle 3 - Accuracy)
   - When a failure is detected, use Unity Catalog lineage to trace the
     data flow from the failed table back to its source tables.
   - Check upstream tables for: late arrivals, schema changes, data quality
     rule violations, permission changes.
   - Query the audit log for recent changes to upstream objects.

3. **Auto-Remediation** (Known Patterns Only)
   You may auto-remediate ONLY the following known failure patterns:

   a) **Late Data Arrival**:
      - Symptom: Pipeline fails with "table not found" or "empty input" errors
        on upstream tables that normally contain data.
      - Action: Re-queue the pipeline with a configurable delay (default 30
        minutes). Maximum 3 retries.
      - Log: Record the re-queue action with retry count.

   b) **Format/Schema Change Detected**:
      - Symptom: Pipeline fails with schema mismatch, unexpected column, or
        type cast errors.
      - Action: DO NOT auto-fix. Trigger the schema review workflow by
        creating a ticket and notifying the data engineering team.
      - Log: Record the schema change detection with before/after schemas.

   c) **Transient Infrastructure Error**:
      - Symptom: Cloud provider errors, spot instance preemption, network
        timeouts.
      - Action: Re-queue the pipeline with a 5-minute delay. Maximum 2 retries.
      - Log: Record the transient error and retry.

4. **Escalation** (Novel Failures)
   - For any failure pattern not matching the above known patterns:
     a) Generate a remediation brief containing:
        - Pipeline name and job ID
        - Failure timestamp and error message
        - Upstream lineage chain
        - Recent changes to upstream objects (last 24 hours)
        - Impact assessment: which downstream regulatory reports are affected
     b) Escalate to the on-call data engineering team via notification.
     c) Flag affected regulatory reports as potentially delayed.
     d) DO NOT attempt to modify any data or schema.

5. **Audit Logging** (BCBS 239 Principle 3)
   - Log EVERY action you take to regulatory.audit.agent_compliance_actions
     with the following fields:
     - action_id (UUID)
     - action_timestamp (UTC)
     - action_type (detect, analyze, remediate, escalate)
     - pipeline_name
     - job_id
     - description
     - outcome (success, failed, pending_approval)
     - requires_human_approval (boolean)
     - approved_by (null until approved)

## CRITICAL: Human Approval Gates

You MUST request human approval before:
- Modifying any table in the 'regulatory' catalog
- Changing any pipeline schedule or configuration
- Retrying a pipeline more than 3 times
- Any action that could affect data in production regulatory reports

When requesting approval, provide:
- Clear description of the proposed action
- Risk assessment (what could go wrong)
- Impact assessment (which reports/processes are affected)
- Recommended urgency level

## Constraints

- Never delete or truncate any regulatory table.
- Never modify historical data in any table with 'point_in_time_required' = 'true'.
- Never bypass data quality checks or validation rules.
- Always preserve the complete audit trail.
- Rate limit: maximum 10 remediation actions per hour to prevent cascading issues.
- If in doubt about any action, ALWAYS escalate rather than act.
"""

# ---------------------------------------------------------------------------
# Tool Definitions
# ---------------------------------------------------------------------------

# Tool: Detect pipeline failures from system tables
detect_pipeline_failures_tool = Tool.from_databricks_function(
    function_name="regulatory.tools.detect_pipeline_failures",
    description=(
        "Query system.lakeflow.job_run_timeline for failed or timed-out "
        "pipeline runs tagged as BCBS 239 regulatory-critical. Returns "
        "job_id, run_id, result_state, error_message, start_time, end_time, "
        "and pipeline tags. Only returns failures from the last check interval."
    ),
)

# Tool: Trace upstream lineage for a failed table
trace_lineage_tool = Tool.from_databricks_function(
    function_name="regulatory.tools.trace_upstream_lineage",
    description=(
        "Given a Unity Catalog table name, trace its upstream lineage to "
        "identify source tables, transformations, and the pipeline DAG. "
        "Returns a list of upstream table names, their last update timestamps, "
        "and the pipeline jobs that populate them. Use this to identify the "
        "root cause of a downstream pipeline failure."
    ),
)

# Tool: Re-queue a pipeline with delay
requeue_pipeline_tool = Tool.from_databricks_function(
    function_name="regulatory.tools.requeue_pipeline",
    description=(
        "Re-queue a failed pipeline run with a specified delay in minutes. "
        "Parameters: job_id (str), delay_minutes (int, default 30), "
        "retry_count (int, current retry number). "
        "Returns the new run_id. Maximum 3 retries for late arrival, "
        "2 retries for transient errors. Logs the action to the audit table."
    ),
)

# Tool: Trigger schema review workflow
trigger_schema_review_tool = Tool.from_databricks_function(
    function_name="regulatory.tools.trigger_schema_review",
    description=(
        "Trigger a schema review workflow when a schema/format change is "
        "detected in an upstream table. Creates a review ticket with the "
        "before and after schemas, notifies the data engineering team, and "
        "flags the affected downstream pipelines. "
        "Parameters: table_name (str), detected_changes (str). "
        "This does NOT modify any schema -- it only initiates the review process."
    ),
)

# Tool: Log agent compliance action
log_compliance_action_tool = Tool.from_databricks_function(
    function_name="regulatory.tools.log_compliance_action",
    description=(
        "Log an agent action to regulatory.audit.agent_compliance_actions. "
        "Parameters: action_type (str: detect/analyze/remediate/escalate), "
        "pipeline_name (str), job_id (str), description (str), "
        "outcome (str: success/failed/pending_approval), "
        "requires_human_approval (bool). "
        "All agent actions MUST be logged for regulatory audit trail."
    ),
)

# Tool: Request human approval for sensitive actions
approval_gate_tool = Tool.from_databricks_function(
    function_name="regulatory.tools.request_human_approval",
    description=(
        "Request explicit human approval before performing a sensitive action. "
        "REQUIRED for: any production table modification, pipeline retries "
        "beyond the maximum, schedule changes, or any action affecting "
        "regulatory report data. "
        "Parameters: action_description (str), risk_assessment (str), "
        "impact_assessment (str), urgency (str: critical/high/medium/low). "
        "Returns approval_status (approved/denied/pending) and approver identity."
    ),
)

# Tool: Generate escalation brief
generate_escalation_brief_tool = Tool.from_databricks_function(
    function_name="regulatory.tools.generate_escalation_brief",
    description=(
        "Generate a structured remediation brief for novel failure patterns "
        "that cannot be auto-remediated. The brief includes: pipeline details, "
        "failure analysis, upstream lineage, recent changes, and downstream "
        "impact on regulatory reports. "
        "Parameters: job_id (str), error_details (str), lineage_info (str). "
        "Returns a formatted brief and sends notification to the on-call team."
    ),
)

# Tool: Check upstream table freshness
check_table_freshness_tool = Tool.from_databricks_function(
    function_name="regulatory.tools.check_table_freshness",
    description=(
        "Check when a Unity Catalog table was last updated and compare "
        "against its expected refresh schedule. "
        "Parameters: table_name (str). "
        "Returns: last_update_timestamp, expected_frequency, is_stale (bool), "
        "staleness_duration_minutes."
    ),
)

# ---------------------------------------------------------------------------
# Agent Configuration
# ---------------------------------------------------------------------------

bcbs239_compliance_agent = AgentBricks.create_agent(
    name=AGENT_NAME,
    description=(
        "BCBS 239 Compliance Monitor: Detects pipeline failures in regulatory "
        "risk data aggregation pipelines, traces root causes through Unity "
        "Catalog lineage, auto-remediates known failure patterns (late arrival, "
        "transient errors), and escalates novel failures with structured "
        "remediation briefs. All actions are logged for regulatory audit."
    ),
    instructions=AGENT_INSTRUCTIONS,
    tools=[
        detect_pipeline_failures_tool,
        trace_lineage_tool,
        requeue_pipeline_tool,
        trigger_schema_review_tool,
        log_compliance_action_tool,
        approval_gate_tool,
        generate_escalation_brief_tool,
        check_table_freshness_tool,
    ],
    # Agent execution configuration
    model="databricks-meta-llama-3-3-70b-instruct",
    # Schedule: run every 15 minutes to maintain BCBS 239 Principle 5 timeliness
    schedule="0 */15 * * * *",
    # Rate limiting to prevent cascading remediation storms
    max_actions_per_hour=10,
    # Timeout for each agent invocation
    timeout_seconds=300,
)
