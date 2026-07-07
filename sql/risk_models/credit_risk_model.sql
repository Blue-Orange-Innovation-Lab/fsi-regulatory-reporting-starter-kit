-- =============================================================================
-- Credit Risk Data Model
-- Regulatory Framework: BCBS 239 / Basel III
-- Domain: Credit Risk
--
-- Tables:
--   regulatory.credit_risk.counterparty_exposures
--   regulatory.credit_risk.credit_risk_metrics
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS regulatory.credit_risk
COMMENT 'Credit risk data model supporting BCBS 239 risk data aggregation and reporting requirements.';

-- -----------------------------------------------------------------------------
-- Counterparty Exposures
-- Stores individual counterparty-level credit exposure data including risk
-- weights and risk-weighted assets per Basel III standardised/IRB approaches.
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS regulatory.credit_risk.counterparty_exposures (
  counterparty_id       STRING        NOT NULL  COMMENT 'Unique identifier for the counterparty.',
  exposure_class        STRING        NOT NULL  COMMENT 'Basel exposure class: corporate, sovereign, bank, retail, equity, securitization, other.',
  exposure_amount       DECIMAL(20,4) NOT NULL  COMMENT 'Gross exposure amount before risk weighting.',
  risk_weight           DECIMAL(10,6) NOT NULL  COMMENT 'Applicable risk weight (0.000000 to 1.250000+).',
  risk_weighted_asset   DECIMAL(20,4) NOT NULL  COMMENT 'Risk-weighted asset amount (exposure_amount * risk_weight).',
  reporting_entity      STRING        NOT NULL  COMMENT 'Legal entity or consolidated group reporting this exposure.',
  reporting_currency    STRING        NOT NULL  COMMENT 'ISO 4217 currency code for reported amounts.',
  as_of_date            DATE          NOT NULL  COMMENT 'Business date the exposure snapshot represents.',
  source_system         STRING        NOT NULL  COMMENT 'Originating system of record for lineage tracing.',
  loaded_by             STRING        NOT NULL  COMMENT 'Identity of the pipeline or user that loaded this record.',
  load_timestamp        TIMESTAMP     NOT NULL  COMMENT 'UTC timestamp when the record was ingested.'
)
USING DELTA
COMMENT 'Counterparty-level credit exposures for BCBS 239 risk data aggregation. Each row represents a single counterparty exposure snapshot at a point in time, enabling accurate and timely risk reporting per Principle 3 (Accuracy and Integrity) and Principle 4 (Completeness).'
TBLPROPERTIES (
  'delta.enableChangeDataFeed'          = 'true',
  'delta.logRetentionDuration'          = 'interval 2555 days',   -- 7 years
  'delta.deletedFileRetentionDuration'  = 'interval 2555 days',
  'regulatory_framework'                = 'BCBS239',
  'risk_domain'                         = 'credit_risk',
  'bcbs239_principle'                   = 'P3_accuracy_integrity,P4_completeness,P6_adaptability',
  'data_criticality'                    = 'regulatory_critical',
  'point_in_time_required'              = 'true'
);

ALTER TABLE regulatory.credit_risk.counterparty_exposures
  SET TAGS ('governance.classification' = 'confidential',
            'governance.retention_years' = '7',
            'governance.data_owner' = 'credit_risk_team',
            'regulatory.framework' = 'BCBS239',
            'regulatory.domain' = 'credit_risk');

-- -----------------------------------------------------------------------------
-- Credit Risk Metrics
-- Aggregated credit risk metrics by entity and exposure class, including
-- total EAD, RWA, capital ratios, and Tier 1 capital.
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS regulatory.credit_risk.credit_risk_metrics (
  entity_id             STRING        NOT NULL  COMMENT 'Legal entity or consolidated group identifier.',
  exposure_class        STRING        NOT NULL  COMMENT 'Basel exposure class for aggregation.',
  total_ead             DECIMAL(20,4) NOT NULL  COMMENT 'Total Exposure at Default for the entity and class.',
  total_rwa             DECIMAL(20,4) NOT NULL  COMMENT 'Total Risk-Weighted Assets for the entity and class.',
  capital_ratio         DECIMAL(10,6) NOT NULL  COMMENT 'Capital adequacy ratio (capital / RWA).',
  tier1_capital         DECIMAL(20,4) NOT NULL  COMMENT 'Tier 1 capital amount allocated.',
  reporting_date        DATE          NOT NULL  COMMENT 'Reporting period end date.',
  calculation_version   STRING        NOT NULL  COMMENT 'Version identifier for the calculation methodology or pipeline run.'
)
USING DELTA
COMMENT 'Aggregated credit risk metrics supporting Basel III capital adequacy reporting. Provides entity-level EAD, RWA, and capital ratios per BCBS 239 Principle 2 (Data Architecture) and Principle 5 (Timeliness).'
TBLPROPERTIES (
  'delta.enableChangeDataFeed'          = 'true',
  'delta.logRetentionDuration'          = 'interval 2555 days',
  'delta.deletedFileRetentionDuration'  = 'interval 2555 days',
  'regulatory_framework'                = 'BCBS239',
  'risk_domain'                         = 'credit_risk',
  'bcbs239_principle'                   = 'P2_data_architecture,P5_timeliness,P6_adaptability',
  'data_criticality'                    = 'regulatory_critical',
  'point_in_time_required'              = 'true'
);

ALTER TABLE regulatory.credit_risk.credit_risk_metrics
  SET TAGS ('governance.classification' = 'confidential',
            'governance.retention_years' = '7',
            'governance.data_owner' = 'credit_risk_team',
            'regulatory.framework' = 'BCBS239',
            'regulatory.domain' = 'credit_risk');
