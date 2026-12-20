-- =============================================================================
-- VoltPay: Real-Time FinTech Payments & Fraud Engine
-- VoltDB DDL Schema — showcases core VoltDB / Volt Active Data features
-- =============================================================================
-- Feature Guide:
--   1. REPLICATED tables        -> lock-free local joins inside every partition
--   2. PARTITIONED tables       -> sharded by account_id for linear scale
--   3. USING TTL                -> bounded RAM sliding window for velocity checks
--   4. MATERIALIZED VIEWS       -> inline real-time aggregations (no table scans)
--   5. EXPORT STREAMS           -> real-time event streaming out to external sinks
--   6. JAVA STORED PROCEDURES   -> single-partition (lock-free) & multi-partition ACID
-- =============================================================================

-- -----------------------------------------------------------------------------
-- 1. REPLICATED REFERENCE TABLES
--    Copied in full to every partition so single-partition procedures can join
--    and read rules locally with zero cross-partition network hops.
-- -----------------------------------------------------------------------------
CREATE TABLE merchant_categories (
    category_code   VARCHAR(24)  NOT NULL,
    display_name    VARCHAR(64)  NOT NULL,
    is_high_risk    TINYINT      DEFAULT 0 NOT NULL,
    risk_score_base INTEGER      DEFAULT 10 NOT NULL,
    PRIMARY KEY (category_code)
);

CREATE TABLE fraud_rules (
    rule_id         VARCHAR(32)  NOT NULL,
    rule_name       VARCHAR(80)  NOT NULL,
    description     VARCHAR(255) NOT NULL,
    threshold_value BIGINT       NOT NULL,
    action          VARCHAR(16)  NOT NULL,   -- 'FLAG' or 'BLOCK'
    is_enabled      TINYINT      DEFAULT 1 NOT NULL,
    updated_at      TIMESTAMP    DEFAULT NOW NOT NULL,
    PRIMARY KEY (rule_id)
);

-- -----------------------------------------------------------------------------
-- 2. PARTITIONED HOT TABLES (Co-located on account_id!)
--    Because accounts, transactions, velocity_events, and fraud_alerts share
--    the same partition column (account_id), ProcessPayment touches ONLY one
--    partition — executing strictly serially with zero locks and zero 2PC!
-- -----------------------------------------------------------------------------
CREATE TABLE accounts (
    account_id      BIGINT       NOT NULL,
    holder_name     VARCHAR(80)  NOT NULL,
    email           VARCHAR(120) NOT NULL,
    tier            VARCHAR(16)  DEFAULT 'STANDARD' NOT NULL, -- STANDARD, GOLD, ENTERPRISE
    home_country    VARCHAR(4)   DEFAULT 'US' NOT NULL,
    balance_cents   BIGINT       NOT NULL,
    daily_limit_cents BIGINT     DEFAULT 500000 NOT NULL,
    status          VARCHAR(16)  DEFAULT 'ACTIVE' NOT NULL,   -- ACTIVE, FROZEN
    created_at      TIMESTAMP    DEFAULT NOW NOT NULL,
    PRIMARY KEY (account_id)
);
PARTITION TABLE accounts ON COLUMN account_id;

CREATE TABLE transactions (
    tx_id           VARCHAR(40)  NOT NULL,
    account_id      BIGINT       NOT NULL,
    counterparty_id BIGINT,                  -- populated for TransferFunds
    merchant_name   VARCHAR(80)  NOT NULL,
    category_code   VARCHAR(24)  NOT NULL,
    country_code    VARCHAR(4)   DEFAULT 'US' NOT NULL,
    amount_cents    BIGINT       NOT NULL,
    tx_type         VARCHAR(16)  DEFAULT 'PAYMENT' NOT NULL,  -- PAYMENT, TRANSFER_OUT, TRANSFER_IN
    decision        VARCHAR(16)  NOT NULL,   -- APPROVED, FLAGGED, BLOCKED, DECLINED
    risk_score      INTEGER      DEFAULT 0 NOT NULL,
    triggered_rules VARCHAR(160) DEFAULT '' NOT NULL,
    latency_micros  INTEGER      DEFAULT 0 NOT NULL,
    created_at      TIMESTAMP    DEFAULT NOW NOT NULL,
    PRIMARY KEY (account_id, tx_id)
);
PARTITION TABLE transactions ON COLUMN account_id;
CREATE INDEX idx_tx_created ON transactions (account_id, created_at);
CREATE INDEX idx_tx_category ON transactions (category_code);

-- -----------------------------------------------------------------------------
-- 3. TTL SLIDING WINDOW TABLE (Automatic Expiration)
--    Stores recent payment events strictly for 60-second velocity checks.
--    VoltDB automatically evicts rows older than 120 seconds in the background
--    so in-memory footprint stays bounded even at 100k+ TPS.
-- -----------------------------------------------------------------------------
CREATE TABLE velocity_events (
    event_id        VARCHAR(40)  NOT NULL,
    account_id      BIGINT       NOT NULL,
    amount_cents    BIGINT       NOT NULL,
    country_code    VARCHAR(4)   DEFAULT 'US' NOT NULL,
    event_ts        TIMESTAMP    DEFAULT NOW NOT NULL,
    PRIMARY KEY (account_id, event_id)
)
USING TTL 120 SECONDS ON COLUMN event_ts;
PARTITION TABLE velocity_events ON COLUMN account_id;
CREATE INDEX idx_vel_account_ts ON velocity_events (account_id, event_ts);
CREATE INDEX idx_vel_ttl ON velocity_events (event_ts);

-- -----------------------------------------------------------------------------
-- 4. FRAUD ALERTS TABLE (Co-located on account_id)
-- -----------------------------------------------------------------------------
CREATE TABLE fraud_alerts (
    alert_id        VARCHAR(40)  NOT NULL,
    account_id      BIGINT       NOT NULL,
    tx_id           VARCHAR(40)  NOT NULL,
    severity        VARCHAR(16)  NOT NULL,   -- MEDIUM, HIGH, CRITICAL
    rule_id         VARCHAR(32)  NOT NULL,
    reason          VARCHAR(200) NOT NULL,
    amount_cents    BIGINT       NOT NULL,
    status          VARCHAR(16)  DEFAULT 'OPEN' NOT NULL,
    created_at      TIMESTAMP    DEFAULT NOW NOT NULL,
    PRIMARY KEY (account_id, alert_id)
);
PARTITION TABLE fraud_alerts ON COLUMN account_id;
CREATE INDEX idx_alert_created ON fraud_alerts (created_at);

-- -----------------------------------------------------------------------------
-- 5. REAL-TIME MATERIALIZED VIEWS
--    VoltDB maintains these incrementally on every COMMIT — zero batch ETL,
--    zero stale caches, instant O(1) analytics queries!
-- -----------------------------------------------------------------------------
CREATE VIEW mv_account_summary (
    account_id,
    decision,
    tx_count,
    total_amount_cents
) AS
SELECT
    account_id,
    decision,
    COUNT(*),
    SUM(amount_cents)
FROM transactions
GROUP BY account_id, decision;

CREATE VIEW mv_category_stats (
    category_code,
    decision,
    tx_count,
    total_amount_cents
) AS
SELECT
    category_code,
    decision,
    COUNT(*),
    SUM(amount_cents)
FROM transactions
GROUP BY category_code, decision;

CREATE VIEW mv_alert_summary (
    severity,
    rule_id,
    alert_count,
    total_amount_cents
) AS
SELECT
    severity,
    rule_id,
    COUNT(*),
    SUM(amount_cents)
FROM fraud_alerts
GROUP BY severity, rule_id;

-- -----------------------------------------------------------------------------
-- 6. EXPORT STREAM (Real-Time Data Pipeline)
--    Write-only, zero-RAM-retention stream pushing flagged/blocked fraud events
--    directly to the 'fraud_export' target configured in deployment.xml.
-- -----------------------------------------------------------------------------
CREATE STREAM fraud_event_stream
PARTITION ON COLUMN account_id
EXPORT TO TARGET fraud_export (
    event_id        VARCHAR(40)  NOT NULL,
    account_id      BIGINT       NOT NULL,
    tx_id           VARCHAR(40)  NOT NULL,
    decision        VARCHAR(16)  NOT NULL,
    risk_score      INTEGER      NOT NULL,
    amount_cents    BIGINT       NOT NULL,
    country_code    VARCHAR(4)   NOT NULL,
    merchant_name   VARCHAR(80)  NOT NULL,
    triggered_rules VARCHAR(160) NOT NULL,
    event_ts        TIMESTAMP    NOT NULL
);

-- -----------------------------------------------------------------------------
-- 7. JAVA STORED PROCEDURES (loaded via init-db.sh using LOAD CLASSES)
--    Notice the mix of single-partition (lock-free, highest TPS) and
--    multi-partition (strong ACID across shards) procedures.
-- -----------------------------------------------------------------------------
-- Single-partition ACID procedures (routed by first parameter = account_id)
CREATE PROCEDURE FROM CLASS com.voltpay.procs.ProcessPayment;
PARTITION PROCEDURE ProcessPayment ON TABLE accounts COLUMN account_id;

CREATE PROCEDURE FROM CLASS com.voltpay.procs.GetAccountSnapshot;
PARTITION PROCEDURE GetAccountSnapshot ON TABLE accounts COLUMN account_id;

CREATE PROCEDURE FROM CLASS com.voltpay.procs.ResetAccountBalance;
PARTITION PROCEDURE ResetAccountBalance ON TABLE accounts COLUMN account_id;

-- Multi-partition ACID procedures (distributed serializable transactions)
CREATE PROCEDURE FROM CLASS com.voltpay.procs.TransferFunds;
CREATE PROCEDURE FROM CLASS com.voltpay.procs.GetGlobalAnalytics;
CREATE PROCEDURE FROM CLASS com.voltpay.procs.ToggleFraudRule;
CREATE PROCEDURE FROM CLASS com.voltpay.procs.GetRecentTransactions;
CREATE PROCEDURE FROM CLASS com.voltpay.procs.GetRecentAlerts;
