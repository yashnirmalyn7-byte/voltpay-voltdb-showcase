-- =============================================================================
-- VoltPay Seed Data (Replicated reference tables + partitioned demo accounts)
-- =============================================================================

-- Replicated: Merchant Categories
INSERT INTO merchant_categories (category_code, display_name, is_high_risk, risk_score_base) VALUES ('GROCERY',     'Groceries & Supermarkets', 0, 5);
INSERT INTO merchant_categories (category_code, display_name, is_high_risk, risk_score_base) VALUES ('RETAIL',      'Retail & Apparel',         0, 10);
INSERT INTO merchant_categories (category_code, display_name, is_high_risk, risk_score_base) VALUES ('SAAS',        'Cloud & Software',         0, 8);
INSERT INTO merchant_categories (category_code, display_name, is_high_risk, risk_score_base) VALUES ('DINING',      'Dining & Cafes',           0, 6);
INSERT INTO merchant_categories (category_code, display_name, is_high_risk, risk_score_base) VALUES ('TRAVEL',      'Airlines & Hotels',        0, 18);
INSERT INTO merchant_categories (category_code, display_name, is_high_risk, risk_score_base) VALUES ('ELECTRONICS', 'Consumer Electronics',     1, 25);
INSERT INTO merchant_categories (category_code, display_name, is_high_risk, risk_score_base) VALUES ('CRYPTO',      'Crypto Exchange',          1, 45);
INSERT INTO merchant_categories (category_code, display_name, is_high_risk, risk_score_base) VALUES ('GAMBLING',    'Online Gaming & Betting',  1, 50);

-- Replicated: Dynamic Fraud Rules (hot-toggleable at runtime with zero downtime!)
INSERT INTO fraud_rules (rule_id, rule_name, description, threshold_value, action, is_enabled) VALUES ('HIGH_AMOUNT',    'High-Value Payment',      'Flags payments exceeding the configured single-transaction threshold (cents).', 250000, 'FLAG',  1);
INSERT INTO fraud_rules (rule_id, rule_name, description, threshold_value, action, is_enabled) VALUES ('VELOCITY_COUNT', 'Rapid Burst Velocity',    'Blocks when an account exceeds N transactions within the 60s TTL window.',        5,      'BLOCK', 1);
INSERT INTO fraud_rules (rule_id, rule_name, description, threshold_value, action, is_enabled) VALUES ('VELOCITY_SUM',   'Sliding Window Spend',    'Flags when 60s cumulative spend exceeds threshold (cents).',                      400000, 'FLAG',  1);
INSERT INTO fraud_rules (rule_id, rule_name, description, threshold_value, action, is_enabled) VALUES ('HIGH_RISK_MCC',  'High-Risk Merchant MCC',  'Flags transactions in CRYPTO, GAMBLING, or ELECTRONICS categories.',              1,      'FLAG',  1);
INSERT INTO fraud_rules (rule_id, rule_name, description, threshold_value, action, is_enabled) VALUES ('GEO_MISMATCH',   'Cross-Border Anomaly',    'Flags payments originating outside the account home country.',                    1,      'FLAG',  1);
INSERT INTO fraud_rules (rule_id, rule_name, description, threshold_value, action, is_enabled) VALUES ('CRITICAL_SCORE', 'Auto-Block Risk Ceiling', 'Blocks payment automatically if combined risk score reaches threshold.',          85,     'BLOCK', 1);

-- Partitioned: Demo Accounts (spread across all 4 VoltDB partitions!)
INSERT INTO accounts (account_id, holder_name, email, tier, home_country, balance_cents, daily_limit_cents, status) VALUES (1001, 'Aarav Mehta',    'aarav.mehta@voltpay.io',    'ENTERPRISE', 'US', 5000000, 1500000, 'ACTIVE');
INSERT INTO accounts (account_id, holder_name, email, tier, home_country, balance_cents, daily_limit_cents, status) VALUES (1002, 'Maya Lin',       'maya.lin@voltpay.io',       'GOLD',       'US', 1850000, 600000,  'ACTIVE');
INSERT INTO accounts (account_id, holder_name, email, tier, home_country, balance_cents, daily_limit_cents, status) VALUES (1003, 'Liam OConnor',   'liam.oconnor@voltpay.io',   'STANDARD',   'GB', 750000,  300000,  'ACTIVE');
INSERT INTO accounts (account_id, holder_name, email, tier, home_country, balance_cents, daily_limit_cents, status) VALUES (1004, 'Sofia Alvarez',  'sofia.alvarez@voltpay.io',  'GOLD',       'ES', 1420000, 500000,  'ACTIVE');
INSERT INTO accounts (account_id, holder_name, email, tier, home_country, balance_cents, daily_limit_cents, status) VALUES (1005, 'Kenji Sato',     'kenji.sato@voltpay.io',     'ENTERPRISE', 'JP', 4200000, 1200000, 'ACTIVE');
INSERT INTO accounts (account_id, holder_name, email, tier, home_country, balance_cents, daily_limit_cents, status) VALUES (1006, 'Nadia Patel',    'nadia.patel@voltpay.io',    'STANDARD',   'IN', 640000,  250000,  'ACTIVE');
INSERT INTO accounts (account_id, holder_name, email, tier, home_country, balance_cents, daily_limit_cents, status) VALUES (1007, 'Lucas Meyer',    'lucas.meyer@voltpay.io',    'GOLD',       'DE', 1980000, 750000,  'ACTIVE');
INSERT INTO accounts (account_id, holder_name, email, tier, home_country, balance_cents, daily_limit_cents, status) VALUES (1008, 'Chloe Brooks',   'chloe.brooks@voltpay.io',   'STANDARD',   'US', 520000,  250000,  'ACTIVE');
