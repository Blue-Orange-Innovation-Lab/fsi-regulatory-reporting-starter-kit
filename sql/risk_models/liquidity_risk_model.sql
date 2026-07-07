-- =============================================================================
-- Liquidity Risk Data Model
-- Regulatory Framework: BCBS 239 / Basel III LCR & NSFR
-- Domain: Liquidity Risk
--
-- Tables:
--   regulatory.liquidity_risk.cash_flows
--   regulatory.liquidity_risk.lcr_nsfr_metrics
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS regulatory.liquidity_risk
COMMENT 'Liquidity risk data model supporting BCBS 239 risk data aggregation and Basel III LCR/NSFR reporting requirements.';

-- -----------------------------------------------------------------------------
-- Cash Flows
-- Projected contractual and behavioural cash flows bucketed by time horizon
-- for LCR/NSFR computation and liquidity stress testing.
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS regulatory.liquidity_risk.cash_flows (
  flow_id             STRING          NOT NULL  COMMENT 'Unique identifier for the cash flow record.',
  entity_id           STRING          NOT NULL  COMMENT 'Legal entity or consolidated group identifier.',
  flow_type           STRING          NOT NULL  COMMENT 'Direction of the cash flow: inflow or outflow.',
  time_bucket         STRING          NOT NULL  COMMENT 'Maturity or time bucket (e.g., overnight, 1w, 2w, 1m, 3m, 6m, 1y, gt1y).',
  amount              DECIMAL(20,4)   NOT NULL  COMMENT 'Cash flow amount in reporting currency.',
  hqla_category       STRING                    COMMENT 'High Quality Liquid Asset category (Level_1, Level_2A, Level_2B, non_HQLA) if applicable.',
  counterparty_type   STRING                    COMMENT 'Counterparty classification (e.g., retail, wholesale, central_bank, financial_institution).',
  as_of_date          DATE            NOT NULL  COMMENT 'Business date the cash flow projection represents.'
)
USING DELTA
COMMENT 'Projected cash flows by time bucket for Basel III LCR and NSFR computation. Supports BCBS 239 Principle 3 (Accuracy and Integrity) and Principle 4 (Completeness) by capturing all material inflows and outflows with full counterparty and HQLA attribution.'
TBLPROPERTIES (
  'delta.enableChangeDataFeed'          = 'true',
  'delta.logRetentionDuration'          = 'interval 2555 days',
  'delta.deletedFileRetentionDuration'  = 'interval 2555 days',
  'regulatory_framework'                = 'BCBS239',
  'risk_domain'                         = 'liquidity_risk',
  'bcbs239_principle'                   = 'P3_accuracy_integrity,P4_completeness,P6_adaptability',
  'data_criticality'                    = 'regulatory_critical',
  'point_in_time_required'              = 'true'
);

ALTER TABLE regulatory.liquidity_risk.cash_flows
  SET TAGS ('governance.classification' = 'confidential',
            'governance.retention_years' = '7',
            'governance.data_owner' = 'liquidity_risk_team',
            'regulatory.framework' = 'BCBS239',
            'regulatory.domain' = 'liquidity_risk');

-- -----------------------------------------------------------------------------
-- LCR / NSFR Metrics
-- Aggregated Liquidity Coverage Ratio and Net Stable Funding Ratio metrics
-- by reporting entity, computed from the underlying cash flow data.
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS regulatory.liquidity_risk.lcr_nsfr_metrics (
  entity_id             STRING        NOT NULL  COMMENT 'Legal entity or consolidated group identifier.',
  lcr_ratio             DECIMAL(10,6) NOT NULL  COMMENT 'Liquidity Coverage Ratio (HQLA / Total Net Cash Outflows over 30 days).',
  nsfr_ratio            DECIMAL(10,6) NOT NULL  COMMENT 'Net Stable Funding Ratio (Available Stable Funding / Required Stable Funding).',
  total_hqla            DECIMAL(20,4) NOT NULL  COMMENT 'Total High Quality Liquid Assets.',
  total_net_outflows    DECIMAL(20,4) NOT NULL  COMMENT 'Total net cash outflows over the 30-day stress horizon.',
  total_asf             DECIMAL(20,4) NOT NULL  COMMENT 'Total Available Stable Funding for NSFR.',
  total_rsf             DECIMAL(20,4) NOT NULL  COMMENT 'Total Required Stable Funding for NSFR.',
  reporting_date        DATE          NOT NULL  COMMENT 'Reporting period end date.'
)
USING DELTA
COMMENT 'Aggregated LCR and NSFR metrics per Basel III liquidity requirements. Supports BCBS 239 Principle 2 (Data Architecture) for consistent aggregation and Principle 5 (Timeliness) for regulatory submission deadlines.'
TBLPROPERTIES (
  'delta.enableChangeDataFeed'          = 'true',
  'delta.logRetentionDuration'          = 'interval 2555 days',
  'delta.deletedFileRetentionDuration'  = 'interval 2555 days',
  'regulatory_framework'                = 'BCBS239',
  'risk_domain'                         = 'liquidity_risk',
  'bcbs239_principle'                   = 'P2_data_architecture,P5_timeliness,P6_adaptability',
  'data_criticality'                    = 'regulatory_critical',
  'point_in_time_required'              = 'true'
);

ALTER TABLE regulatory.liquidity_risk.lcr_nsfr_metrics
  SET TAGS ('governance.classification' = 'confidential',
            'governance.retention_years' = '7',
            'governance.data_owner' = 'liquidity_risk_team',
            'regulatory.framework' = 'BCBS239',
            'regulatory.domain' = 'liquidity_risk');
