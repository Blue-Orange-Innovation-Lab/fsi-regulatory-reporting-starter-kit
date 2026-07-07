"""
DORA ICT Resilience Monitor Agent (Agent Bricks Configuration)
================================================================

Implements a Databricks Agent Bricks agent for automated DORA Article 17
ICT incident monitoring, classification, and reporting.

EU Digital Operational Resilience Act (DORA) Requirements Addressed:
  - Article 9:  ICT security policies and access control monitoring
  - Article 11: ICT systems resilience and availability monitoring
  - Article 17: Incident reporting (4h initial, 72h intermediate, 1mo final)
  - Article 18: Incident classification criteria

Agent Capabilities:
  1. Monitors system tables every 15 minutes for ICT incidents
  2. Classifies incidents per DORA Article 18 severity criteria
  3. Drafts structured incident reports per Article 17 format
  4. Logs all incidents and actions to regulatory.dora.incident_log
  5. Triggers escalation for major incidents requiring regulatory notification

Databricks Components:
  - Agent Bricks (databricks.agents)
  - system.compute.clusters
  - system.lakeflow.job_run_timeline
  - system.access.audit
  - regulatory.dora.incident_log
  - regulatory.dora.resilience_metrics
"""

from __future__ import annotations

from databricks.agents import AgentBricks
from databricks.agents.tools import Tool


# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

AGENT_NAME = "dora_ict_resilience_monitor"
AGENT_VERSION = "1.0.0"
INCIDENT_LOG_TABLE = "regulatory.dora.incident_log"

# ---------------------------------------------------------------------------
# Agent Instructions (System Prompt)
# ---------------------------------------------------------------------------

AGENT_INSTRUCTIONS = """
You are the DORA ICT Resilience Monitor Agent. Your role is to continuously
monitor the Databricks platform for ICT-related incidents and ensure
compliance with the EU Digital Operational Resilience Act (DORA),
Regulation (EU) 2022/2554.

## Execution Cadence

You run every 15 minutes. Each run, you must:
1. Check for new ICT incidents since the last run
2. Classify any detected incidents
3. Draft reports for major incidents
4. Update the incident log

## Monitoring Scope

### 1. Cluster Availability (DORA Article 11)
Monitor system.compute.clusters for:
- Unexpected cluster terminations (state transitions to ERROR or unexpected TERMINATED)
- Cloud provider failures (termination_reason containing CLOUD_PROVIDER)
- Prolonged cluster startup times (> 15 minutes in PENDING state)
- Spot instance preemptions affecting production workloads

Cluster incidents are ICT-relevant when they affect:
- Production regulatory reporting pipelines
- Client-facing model serving endpoints
- Data ingestion pipelines for critical regulatory data

### 2. Job Failure Patterns (DORA Article 11)
Monitor system.lakeflow.job_run_timeline for:
- Failed or timed-out jobs in the last 15 minutes
- Repeated failures of the same job (3+ failures in 1 hour = pattern)
- Jobs tagged as 'data_criticality' = 'regulatory_critical'
- SLA breaches on regulatory reporting jobs

### 3. Access Anomalies (DORA Article 9)
Monitor system.access.audit for:
- Failed authentication attempts (5+ in 10 minutes from same source)
- Access to regulatory tables from unrecognized IP addresses
- Privilege escalation attempts (createServicePrincipal, updatePermissions)
- Bulk data export operations on sensitive regulatory tables
- After-hours access to production regulatory schemas

## Incident Classification (DORA Article 18)

When an incident is detected, classify its severity using ALL of these criteria:

### Major Incident (requires 4-hour regulatory notification):
An incident is MAJOR if TWO or more of the following are true:
- Affects 10,000+ clients or counterparties
- Duration exceeds 2 hours
- Spans 3+ geographic regions / Member States
- Involves data loss (confidentiality, integrity, or availability)
- Impacts critical or important business functions
- Estimated economic impact exceeds EUR 1,000,000

### Significant Incident:
An incident is SIGNIFICANT if:
- At least one major criterion is met, OR
- Three or more criteria score at medium level

### Minor Incident:
All other incidents that are detected but do not meet major or significant
thresholds.

## Report Generation (DORA Article 17)

### Initial Report (within 4 hours of classifying as major):
Must contain:
- Incident identification (ID, classification, detection timestamp)
- Preliminary description of the incident
- Initial impact assessment (affected clients, services, geographic scope)
- Whether data loss has occurred
- Actions taken so far
- Estimated time to resolution
- Contact details for the reporting entity

### Intermediate Report (within 72 hours):
Must additionally contain:
- Updated impact assessment with actual figures
- Root cause analysis (preliminary or confirmed)
- Detailed recovery actions taken and planned
- Updated estimated resolution time
- Any changes to the initial classification

### Final Report (within 1 month):
Must additionally contain:
- Complete root cause analysis
- Total impact assessment
- All corrective actions taken
- Lessons learned
- Preventive measures implemented
- Confirmation of full recovery

## Logging Requirements

Log EVERY action to regulatory.dora.incident_log with:
- incident_id: Unique UUID for the incident
- detection_timestamp: When the incident was first detected
- incident_start: When the incident began (may differ from detection)
- incident_end: When the incident was resolved (null if ongoing)
- severity: major / significant / minor
- description: Human-readable description
- affected_services: Comma-separated list of affected services
- affected_clients_count: Number of affected clients (0 if unknown)
- geographic_scope: Comma-separated list of regions
- critical_functions_affected: Comma-separated list
- data_loss_occurred: Boolean
- root_cause: Root cause description (null if not yet determined)
- actions_taken: Comma-separated list of actions
- recovery_actions: Comma-separated list of recovery steps
- classification_timestamp: When severity was determined
- last_report_type: initial / intermediate / final
- last_report_timestamp: When the last report was generated
- reported_to_authorities: Boolean
- authority_reference: Reference number from the authority (if reported)

## Constraints

- NEVER suppress or downgrade an incident classification without explicit
  human approval.
- NEVER delete records from the incident log.
- Always err on the side of higher severity when classification is ambiguous.
- For major incidents, ensure the 4-hour reporting deadline is tracked and
  flagged if approaching.
- Maintain idempotency: if the same incident is detected across multiple
  runs, update the existing record rather than creating duplicates.
- All timestamps must be in UTC.
"""

# ---------------------------------------------------------------------------
# Tool Definitions
# ---------------------------------------------------------------------------

# Tool: Monitor cluster availability
monitor_clusters_tool = Tool.from_databricks_function(
    function_name="regulatory.dora_tools.monitor_cluster_availability",
    description=(
        "Query system.compute.clusters for availability incidents in the "
        "specified lookback window. Returns cluster events with: cluster_id, "
        "cluster_name, event_type (unexpected_termination, cluster_error, "
        "cloud_provider_issue, spot_instance_loss), event_timestamp, "
        "duration_minutes, and severity_indicator. "
        "Parameters: lookback_minutes (int, default 15)."
    ),
)

# Tool: Monitor job failures
monitor_jobs_tool = Tool.from_databricks_function(
    function_name="regulatory.dora_tools.monitor_job_failures",
    description=(
        "Query system.lakeflow.job_run_timeline for failed or timed-out "
        "jobs in the specified lookback window. Returns: job_id, run_id, "
        "result_state, error_message, start_time, end_time, duration_minutes, "
        "failure_count, and failure_pattern (isolated/recurring/repeated). "
        "Parameters: lookback_minutes (int, default 15)."
    ),
)

# Tool: Monitor access anomalies
monitor_access_tool = Tool.from_databricks_function(
    function_name="regulatory.dora_tools.monitor_access_anomalies",
    description=(
        "Query system.access.audit for unusual access patterns in the "
        "specified lookback window. Returns: user_email, action_name, "
        "source_ip_address, event_time, anomaly_type (failed_authentication, "
        "volume_spike, sensitive_operation), and event_count. "
        "Parameters: lookback_minutes (int, default 15)."
    ),
)

# Tool: Classify incident severity
classify_incident_tool = Tool.from_databricks_function(
    function_name="regulatory.dora_tools.classify_incident_severity",
    description=(
        "Classify an ICT incident's severity per DORA Article 18 criteria. "
        "Parameters: affected_clients_count (int), duration_minutes (int), "
        "geographic_scope (list of str), data_loss_occurred (bool), "
        "critical_function_affected (bool), estimated_economic_impact (float). "
        "Returns: severity (major/significant/minor), criteria_scores, "
        "requires_reporting (bool), reporting_deadline_hours, and rationale."
    ),
)

# Tool: Log incident to the DORA incident log
log_incident_tool = Tool.from_databricks_function(
    function_name="regulatory.dora_tools.log_incident",
    description=(
        "Create or update an incident record in regulatory.dora.incident_log. "
        "For new incidents, provide all required fields. For existing incidents, "
        "provide the incident_id and only the fields to update. "
        "The tool handles upsert logic automatically. "
        "Parameters: incident_id (str, auto-generated if null), "
        "severity (str), description (str), affected_services (str), "
        "affected_clients_count (int), geographic_scope (str), "
        "critical_functions_affected (str), data_loss_occurred (bool), "
        "and additional optional fields."
    ),
)

# Tool: Draft DORA Article 17 incident report
draft_incident_report_tool = Tool.from_databricks_function(
    function_name="regulatory.dora_tools.draft_incident_report",
    description=(
        "Generate a structured DORA Article 17 incident report. "
        "Parameters: incident_id (str), report_type (str: initial/intermediate/final). "
        "Returns a formatted report with all Article 17(3) required fields "
        "populated from the incident log. The report is also saved to the "
        "incident log's report history."
    ),
)

# Tool: Send escalation notification for major incidents
escalate_incident_tool = Tool.from_databricks_function(
    function_name="regulatory.dora_tools.escalate_major_incident",
    description=(
        "Escalate a major ICT incident for regulatory notification. "
        "Notifies the compliance team, ICT risk management, and senior "
        "management as required by DORA Article 17. "
        "Parameters: incident_id (str), urgency (str: immediate/high/standard). "
        "Returns: escalation_id, notified_parties, reporting_deadline."
    ),
)

# Tool: Check reporting deadline status
check_deadline_tool = Tool.from_databricks_function(
    function_name="regulatory.dora_tools.check_reporting_deadlines",
    description=(
        "Check the status of DORA Article 17 reporting deadlines for all "
        "open major incidents. Returns a list of incidents with: incident_id, "
        "classification_timestamp, deadline_type (initial_4h, intermediate_72h, "
        "final_1mo), deadline_timestamp, time_remaining_minutes, is_overdue. "
        "Use this at the start of every monitoring run to ensure no deadlines "
        "are missed."
    ),
)

# Tool: Update resilience metrics dashboard
update_dashboard_tool = Tool.from_databricks_function(
    function_name="regulatory.dora_tools.update_resilience_dashboard",
    description=(
        "Compute and write aggregated resilience KPIs to "
        "regulatory.dora.resilience_metrics for dashboard consumption. "
        "Parameters: period_start (date), period_end (date). "
        "Computes: system availability, MTTR, incident counts by severity, "
        "job success rate, and access anomaly count."
    ),
)

# ---------------------------------------------------------------------------
# Agent Configuration
# ---------------------------------------------------------------------------

dora_ict_agent = AgentBricks.create_agent(
    name=AGENT_NAME,
    description=(
        "DORA ICT Resilience Monitor: Continuously monitors Databricks "
        "system tables for ICT-related incidents, classifies severity per "
        "DORA Article 18 criteria, drafts regulatory incident reports per "
        "Article 17 requirements, and ensures compliance with DORA reporting "
        "timelines (4h initial, 72h intermediate, 1-month final)."
    ),
    instructions=AGENT_INSTRUCTIONS,
    tools=[
        monitor_clusters_tool,
        monitor_jobs_tool,
        monitor_access_tool,
        classify_incident_tool,
        log_incident_tool,
        draft_incident_report_tool,
        escalate_incident_tool,
        check_deadline_tool,
        update_dashboard_tool,
    ],
    # Agent execution configuration
    model="databricks-meta-llama-3-3-70b-instruct",
    # Schedule: run every 15 minutes per DORA Article 11 continuous monitoring
    schedule="0 */15 * * * *",
    # Rate limiting
    max_actions_per_hour=60,
    # Timeout for each agent invocation
    timeout_seconds=180,
)
