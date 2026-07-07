-- =============================================================================
-- Market Risk Data Model
-- Regulatory Framework: BCBS 239 / FRTB
-- Domain: Market Risk
--
-- Tables:
--   regulatory.market_risk.positions
--   regulatory.market_risk.var_metrics
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS regulatory.market_risk
COMMENT 'Market risk data model supporting BCBS 239 risk data aggregation and FRTB reporting requirements.';

-- -----------------------------------------------------------------------------
-- Positions
-- Trading book positions with Greeks and sensitivities for market risk
-- measurement under the Fundamental Review of the Trading Book (FRTB).
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS regulatory.market_risk.positions (
  position_id         STRING          NOT NULL  COMMENT 'Unique identifier for the trading position.',
  book_id             STRING          NOT NULL  COMMENT 'Trading book or desk identifier.',
  instrument_type     STRING          NOT NULL  COMMENT 'Instrument classification (e.g., equity, fixed_income, fx, commodity, derivative).',
  notional            DECIMAL(20,4)   NOT NULL  COMMENT 'Notional or face value of the position.',
  market_value        DECIMAL(20,4)   NOT NULL  COMMENT 'Mark-to-market value of the position.',
  delta_sensitivity   DECIMAL(20,8)   NOT NULL  COMMENT 'First-order price sensitivity (delta).',
  gamma               DECIMAL(20,8)             COMMENT 'Second-order price sensitivity (gamma).',
  vega                DECIMAL(20,8)             COMMENT 'Sensitivity to implied volatility changes.',
  theta               DECIMAL(20,8)             COMMENT 'Time decay sensitivity.',
  reporting_entity    STRING          NOT NULL  COMMENT 'Legal entity or consolidated group reporting this position.',
  as_of_date          DATE            NOT NULL  COMMENT 'Business date the position snapshot represents.'
)
USING DELTA
COMMENT 'Trading book positions with risk sensitivities (Greeks) for FRTB and BCBS 239 market risk reporting. Supports Principle 3 (Accuracy and Integrity) through point-in-time position snapshots and Principle 4 (Completeness) via full book coverage.'
TBLPROPERTIES (
  'delta.enableChangeDataFeed'          = 'true',
  'delta.logRetentionDuration'          = 'interval 2555 days',
  'delta.deletedFileRetentionDuration'  = 'interval 2555 days',
  'regulatory_framework'                = 'BCBS239',
  'risk_domain'                         = 'market_risk',
  'bcbs239_principle'                   = 'P3_accuracy_integrity,P4_completeness,P6_adaptability',
  'data_criticality'                    = 'regulatory_critical',
  'point_in_time_required'              = 'true'
);

ALTER TABLE regulatory.market_risk.positions
  SET TAGS ('governance.classification' = 'confidential',
            'governance.retention_years' = '7',
            'governance.data_owner' = 'market_risk_team',
            'regulatory.framework' = 'BCBS239',
            'regulatory.domain' = 'market_risk');

-- -----------------------------------------------------------------------------
-- VaR Metrics
-- Value-at-Risk and related regulatory market risk capital metrics
-- aggregated by entity and trading book.
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS regulatory.market_risk.var_metrics (
  entity_id                 STRING        NOT NULL  COMMENT 'Legal entity or consolidated group identifier.',
  book_id                   STRING        NOT NULL  COMMENT 'Trading book or desk identifier.',
  var_99_1d                 DECIMAL(20,4) NOT NULL  COMMENT 'Value-at-Risk at 99% confidence, 1-day horizon.',
  var_99_10d                DECIMAL(20,4) NOT NULL  COMMENT 'Value-at-Risk at 99% confidence, 10-day horizon.',
  stressed_var              DECIMAL(20,4) NOT NULL  COMMENT 'Stressed VaR using a period of significant financial stress.',
  incremental_risk_charge   DECIMAL(20,4) NOT NULL  COMMENT 'Incremental risk charge for default and migration risk.',
  reporting_date            DATE          NOT NULL  COMMENT 'Reporting period end date.'
)
USING DELTA
COMMENT 'Aggregated Value-at-Risk and regulatory market risk capital metrics. Supports BCBS 239 Principle 5 (Timeliness) for daily risk reporting and Principle 2 (Data Architecture) for consistent risk aggregation across books and entities.'
TBLPROPERTIES (
  'delta.enableChangeDataFeed'          = 'true',
  'delta.logRetentionDuration'          = 'interval 2555 days',
  'delta.deletedFileRetentionDuration'  = 'interval 2555 days',
  'regulatory_framework'                = 'BCBS239',
  'risk_domain'                         = 'market_risk',
  'bcbs239_principle'                   = 'P2_data_architecture,P5_timeliness,P6_adaptability',
  'data_criticality'                    = 'regulatory_critical',
  'point_in_time_required'              = 'true'
);

ALTER TABLE regulatory.market_risk.var_metrics
  SET TAGS ('governance.classification' = 'confidential',
            'governance.retention_years' = '7',
            'governance.data_owner' = 'market_risk_team',
            'regulatory.framework' = 'BCBS239',
            'regulatory.domain' = 'market_risk');
