-- =============================================================================
-- SR 11-7 Model Risk Management Data Model
-- Regulatory Framework: SR 11-7 (Federal Reserve Supervisory Guidance)
-- Domain: Model Risk
--
-- Tables:
--   regulatory.model_risk.model_inventory
--   regulatory.model_risk.validation_records
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS regulatory.model_risk
COMMENT 'Model risk management data model supporting SR 11-7 supervisory guidance on model risk management, including model inventory and validation lifecycle tracking.';

-- -----------------------------------------------------------------------------
-- Model Inventory
-- Central registry of all models subject to SR 11-7 governance, tracking
-- ownership, tiering, validation cadence, and Unity Catalog model URIs.
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS regulatory.model_risk.model_inventory (
  model_id              STRING    NOT NULL  COMMENT 'Unique identifier for the model in the enterprise inventory.',
  model_name            STRING    NOT NULL  COMMENT 'Human-readable name of the model.',
  model_type            STRING    NOT NULL  COMMENT 'Model classification: credit_scoring, market_risk, fraud, pricing, other.',
  model_owner           STRING    NOT NULL  COMMENT 'Business owner accountable for the model.',
  development_date      DATE      NOT NULL  COMMENT 'Date the model was originally developed or deployed.',
  last_validation_date  DATE                COMMENT 'Date of the most recent independent validation.',
  next_validation_due   DATE                COMMENT 'Scheduled date for the next independent validation.',
  model_tier            INT       NOT NULL  COMMENT 'Risk tier (1 = highest risk, 2 = medium, 3 = lower risk) determining validation frequency.',
  status                STRING    NOT NULL  COMMENT 'Current lifecycle status: active, retired, under_review.',
  uc_model_uri          STRING              COMMENT 'Unity Catalog model URI linking to the registered ML model artifact.',
  approval_status       STRING    NOT NULL  COMMENT 'Governance approval status (e.g., approved, pending, revoked).'
)
USING DELTA
COMMENT 'Enterprise model inventory per SR 11-7 requirements. Tracks all models subject to model risk management including tier classification, validation schedules, and linkage to Unity Catalog registered models for full lineage.'
TBLPROPERTIES (
  'delta.enableChangeDataFeed'          = 'true',
  'delta.logRetentionDuration'          = 'interval 2555 days',
  'delta.deletedFileRetentionDuration'  = 'interval 2555 days',
  'regulatory_framework'                = 'SR11_7',
  'risk_domain'                         = 'model_risk',
  'bcbs239_principle'                   = 'P2_data_architecture,P3_accuracy_integrity',
  'data_criticality'                    = 'regulatory_critical',
  'point_in_time_required'              = 'true'
);

ALTER TABLE regulatory.model_risk.model_inventory
  SET TAGS ('governance.classification' = 'confidential',
            'governance.retention_years' = '7',
            'governance.data_owner' = 'model_risk_management',
            'regulatory.framework' = 'SR11_7',
            'regulatory.domain' = 'model_risk');

-- -----------------------------------------------------------------------------
-- Validation Records
-- Audit trail of independent model validations, outcomes, and findings
-- as required by SR 11-7 effective challenge principles.
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS regulatory.model_risk.validation_records (
  validation_id       STRING    NOT NULL  COMMENT 'Unique identifier for the validation event.',
  model_id            STRING    NOT NULL  COMMENT 'Foreign key to model_inventory.model_id.',
  validator           STRING    NOT NULL  COMMENT 'Name or identifier of the independent validator or validation team.',
  validation_type     STRING    NOT NULL  COMMENT 'Type of validation: initial, annual, trigger.',
  outcome             STRING    NOT NULL  COMMENT 'Validation outcome: approved, conditional, rejected.',
  findings_summary    STRING              COMMENT 'Summary of validation findings, limitations, and conditions.',
  validation_date     DATE      NOT NULL  COMMENT 'Date the validation was completed.'
)
USING DELTA
COMMENT 'Independent model validation records per SR 11-7 effective challenge requirements. Captures validation type, outcome, and findings to maintain a complete audit trail of model governance decisions.'
TBLPROPERTIES (
  'delta.enableChangeDataFeed'          = 'true',
  'delta.logRetentionDuration'          = 'interval 2555 days',
  'delta.deletedFileRetentionDuration'  = 'interval 2555 days',
  'regulatory_framework'                = 'SR11_7',
  'risk_domain'                         = 'model_risk',
  'bcbs239_principle'                   = 'P3_accuracy_integrity,P4_completeness',
  'data_criticality'                    = 'regulatory_critical',
  'point_in_time_required'              = 'true'
);

ALTER TABLE regulatory.model_risk.validation_records
  SET TAGS ('governance.classification' = 'confidential',
            'governance.retention_years' = '7',
            'governance.data_owner' = 'model_risk_management',
            'regulatory.framework' = 'SR11_7',
            'regulatory.domain' = 'model_risk');
