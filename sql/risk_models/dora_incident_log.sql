-- =============================================================================
-- DORA ICT Incident and Resilience Data Model
-- Regulatory Framework: DORA (Digital Operational Resilience Act)
-- Domain: Operational Resilience / ICT Risk
--
-- Tables:
--   regulatory.dora.ict_incident_log
--   regulatory.dora.resilience_metrics
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS regulatory.dora
COMMENT 'DORA (Digital Operational Resilience Act) data model for ICT incident management, resilience testing, and regulatory notification tracking.';

-- -----------------------------------------------------------------------------
-- ICT Incident Log
-- Records all ICT-related incidents per DORA Article 17-19 requirements,
-- including severity classification, timeline tracking, client impact,
-- and regulatory notification status.
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS regulatory.dora.ict_incident_log (
  incident_id               STRING      NOT NULL  COMMENT 'Unique identifier for the ICT incident.',
  severity                  STRING      NOT NULL  COMMENT 'Incident severity classification: critical, major, minor.',
  incident_type             STRING      NOT NULL  COMMENT 'Type of ICT incident (e.g., cyber_attack, system_failure, data_breach, third_party_disruption).',
  affected_service          STRING      NOT NULL  COMMENT 'Name of the affected ICT service or system.',
  start_time                TIMESTAMP   NOT NULL  COMMENT 'UTC timestamp when the incident began.',
  detection_time            TIMESTAMP   NOT NULL  COMMENT 'UTC timestamp when the incident was detected.',
  resolution_time           TIMESTAMP             COMMENT 'UTC timestamp when the incident was fully resolved.',
  client_impact_count       BIGINT                COMMENT 'Number of clients or end-users impacted by the incident.',
  geographic_scope          STRING                COMMENT 'Geographic regions affected (e.g., EU, APAC, global).',
  root_cause                STRING                COMMENT 'Root cause analysis summary.',
  remediation_summary       STRING                COMMENT 'Summary of remediation actions taken.',
  dora_notification_status  STRING      NOT NULL  COMMENT 'Regulatory notification lifecycle: pending, initial_sent, detailed_sent, closed.',
  reporter                  STRING      NOT NULL  COMMENT 'Identity of the person or team that reported the incident.'
)
USING DELTA
COMMENT 'ICT incident log per DORA Articles 17-19. Tracks incident lifecycle from detection through resolution and regulatory notification. Supports mandatory incident classification, timeline tracking, and competent authority reporting within prescribed deadlines.'
TBLPROPERTIES (
  'delta.enableChangeDataFeed'          = 'true',
  'delta.logRetentionDuration'          = 'interval 2555 days',
  'delta.deletedFileRetentionDuration'  = 'interval 2555 days',
  'regulatory_framework'                = 'DORA',
  'risk_domain'                         = 'ict_risk',
  'bcbs239_principle'                   = 'P3_accuracy_integrity,P4_completeness,P5_timeliness',
  'data_criticality'                    = 'regulatory_critical',
  'point_in_time_required'              = 'true'
);

ALTER TABLE regulatory.dora.ict_incident_log
  SET TAGS ('governance.classification' = 'confidential',
            'governance.retention_years' = '7',
            'governance.data_owner' = 'ict_risk_team',
            'regulatory.framework' = 'DORA',
            'regulatory.domain' = 'ict_risk');

-- -----------------------------------------------------------------------------
-- Resilience Metrics
-- Aggregated ICT service resilience metrics for DORA digital operational
-- resilience testing and reporting (Article 24-27).
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS regulatory.dora.resilience_metrics (
  entity_id                 STRING        NOT NULL  COMMENT 'Legal entity or consolidated group identifier.',
  service_name              STRING        NOT NULL  COMMENT 'Name of the ICT service being measured.',
  availability_pct          DECIMAL(10,6) NOT NULL  COMMENT 'Service availability percentage over the measurement period.',
  mttr_minutes              DECIMAL(10,2) NOT NULL  COMMENT 'Mean Time to Recovery in minutes.',
  incident_count            INT           NOT NULL  COMMENT 'Number of incidents during the measurement period.',
  measurement_period_start  DATE          NOT NULL  COMMENT 'Start date of the measurement period.',
  measurement_period_end    DATE          NOT NULL  COMMENT 'End date of the measurement period.'
)
USING DELTA
COMMENT 'Aggregated ICT service resilience metrics per DORA Articles 24-27. Tracks availability, recovery times, and incident frequency to support digital operational resilience testing and supervisory reporting.'
TBLPROPERTIES (
  'delta.enableChangeDataFeed'          = 'true',
  'delta.logRetentionDuration'          = 'interval 2555 days',
  'delta.deletedFileRetentionDuration'  = 'interval 2555 days',
  'regulatory_framework'                = 'DORA',
  'risk_domain'                         = 'ict_risk',
  'bcbs239_principle'                   = 'P2_data_architecture,P5_timeliness,P6_adaptability',
  'data_criticality'                    = 'regulatory_critical',
  'point_in_time_required'              = 'true'
);

ALTER TABLE regulatory.dora.resilience_metrics
  SET TAGS ('governance.classification' = 'confidential',
            'governance.retention_years' = '7',
            'governance.data_owner' = 'ict_risk_team',
            'regulatory.framework' = 'DORA',
            'regulatory.domain' = 'ict_risk');
