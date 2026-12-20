package com.voltpay.procs;

import java.util.Date;
import org.voltdb.SQLStmt;
import org.voltdb.VoltProcedure;
import org.voltdb.VoltTable;
import org.voltdb.VoltType;
import org.voltdb.types.TimestampType;

/**
 * Single-Partition ACID Stored Procedure: ProcessPayment
 *
 * Showcases:
 *  - Co-located partition execution (accounts, transactions, velocity_events, fraud_alerts)
 *  - Zero-lock, zero-2PC deterministic execution in a single VoltDB site thread
 *  - Lock-free local join against replicated tables (merchant_categories, fraud_rules)
 *  - Sliding-window velocity checks backed by USING TTL table
 *  - Inline export to fraud_event_stream on FLAGGED / BLOCKED events
 */
public class ProcessPayment extends VoltProcedure {

    public final SQLStmt getAccount = new SQLStmt(
        "SELECT account_id, holder_name, home_country, balance_cents, daily_limit_cents, status " +
        "FROM accounts WHERE account_id = ?;"
    );

    public final SQLStmt getCategory = new SQLStmt(
        "SELECT category_code, is_high_risk, risk_score_base " +
        "FROM merchant_categories WHERE category_code = ?;"
    );

    public final SQLStmt getFraudRules = new SQLStmt(
        "SELECT rule_id, threshold_value, action, is_enabled FROM fraud_rules;"
    );

    public final SQLStmt getVelocityWindow = new SQLStmt(
        "SELECT COUNT(*) AS cnt, COALESCE(SUM(amount_cents), 0) AS sum_cents " +
        "FROM velocity_events WHERE account_id = ? AND event_ts >= ?;"
    );

    public final SQLStmt debitAccount = new SQLStmt(
        "UPDATE accounts SET balance_cents = balance_cents - ? WHERE account_id = ?;"
    );

    public final SQLStmt insertVelocity = new SQLStmt(
        "INSERT INTO velocity_events (event_id, account_id, amount_cents, country_code, event_ts) " +
        "VALUES (?, ?, ?, ?, ?);"
    );

    public final SQLStmt insertTransaction = new SQLStmt(
        "INSERT INTO transactions (" +
        "  tx_id, account_id, counterparty_id, merchant_name, category_code, country_code, " +
        "  amount_cents, tx_type, decision, risk_score, triggered_rules, latency_micros, created_at" +
        ") VALUES (?, ?, NULL, ?, ?, ?, ?, 'PAYMENT', ?, ?, ?, 0, ?);"
    );

    public final SQLStmt insertFraudAlert = new SQLStmt(
        "INSERT INTO fraud_alerts (" +
        "  alert_id, account_id, tx_id, severity, rule_id, reason, amount_cents, status, created_at" +
        ") VALUES (?, ?, ?, ?, ?, ?, ?, 'OPEN', ?);"
    );

    public final SQLStmt exportFraudEvent = new SQLStmt(
        "INSERT INTO fraud_event_stream (" +
        "  event_id, account_id, tx_id, decision, risk_score, amount_cents, " +
        "  country_code, merchant_name, triggered_rules, event_ts" +
        ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?);"
    );

    public VoltTable run(
            long accountId,
            String txId,
            String merchantName,
            String categoryCode,
            String countryCode,
            long amountCents) throws VoltAbortException {

        if (amountCents <= 0) {
            throw new VoltAbortException("Payment amount must be positive.");
        }

        // Deterministic cluster timestamp — safe for HA replication!
        Date nowDate = this.getTransactionTime();
        TimestampType nowTs = new TimestampType(nowDate);
        TimestampType windowStartTs = new TimestampType(nowDate.getTime() - 60_000L);

        // Batch 1: Read partitioned account, replicated category/rules, and TTL velocity window
        voltQueueSQL(getAccount, EXPECT_ZERO_OR_ONE_ROW, accountId);
        voltQueueSQL(getCategory, EXPECT_ZERO_OR_ONE_ROW, categoryCode);
        voltQueueSQL(getFraudRules);
        voltQueueSQL(getVelocityWindow, accountId, windowStartTs);
        VoltTable[] reads = voltExecuteSQL();

        VoltTable accountTbl = reads[0];
        if (accountTbl.getRowCount() == 0) {
            throw new VoltAbortException("Account not found: " + accountId);
        }
        accountTbl.advanceRow();
        String homeCountry = accountTbl.getString("home_country");
        long balanceCents = accountTbl.getLong("balance_cents");
        String status = accountTbl.getString("status");

        int isHighRiskMcc = 0;
        int riskScore = 5;
        VoltTable catTbl = reads[1];
        if (catTbl.advanceRow()) {
            isHighRiskMcc = (int) catTbl.getLong("is_high_risk");
            riskScore = (int) catTbl.getLong("risk_score_base");
        }

        // Parse dynamic fraud rules (replicated table)
        long highAmountThreshold = 250_000L;
        boolean highAmountEnabled = false;
        long velocityCountThreshold = 5L;
        boolean velocityCountEnabled = false;
        long velocitySumThreshold = 400_000L;
        boolean velocitySumEnabled = false;
        boolean highRiskMccEnabled = false;
        boolean geoMismatchEnabled = false;
        long criticalScoreThreshold = 85L;
        boolean criticalScoreEnabled = false;

        VoltTable rulesTbl = reads[2];
        while (rulesTbl.advanceRow()) {
            String ruleId = rulesTbl.getString("rule_id");
            long threshold = rulesTbl.getLong("threshold_value");
            boolean enabled = rulesTbl.getLong("is_enabled") == 1;
            switch (ruleId) {
                case "HIGH_AMOUNT":    highAmountThreshold = threshold; highAmountEnabled = enabled; break;
                case "VELOCITY_COUNT": velocityCountThreshold = threshold; velocityCountEnabled = enabled; break;
                case "VELOCITY_SUM":   velocitySumThreshold = threshold; velocitySumEnabled = enabled; break;
                case "HIGH_RISK_MCC":  highRiskMccEnabled = enabled; break;
                case "GEO_MISMATCH":   geoMismatchEnabled = enabled; break;
                case "CRITICAL_SCORE": criticalScoreThreshold = threshold; criticalScoreEnabled = enabled; break;
                default: break;
            }
        }

        VoltTable velTbl = reads[3];
        velTbl.advanceRow();
        long recentCount = velTbl.getLong("cnt");
        long recentSumCents = velTbl.getLong("sum_cents");

        // Evaluate fraud rules deterministically
        StringBuilder triggered = new StringBuilder();
        String primaryRule = "";
        String primaryReason = "";
        boolean shouldBlock = false;
        boolean shouldFlag = false;

        if (!"ACTIVE".equals(status)) {
            return buildResult(txId, "DECLINED", 100, "ACCOUNT_FROZEN", balanceCents,
                    recentCount, recentSumCents, "Account is frozen", nowTs,
                    accountId, merchantName, categoryCode, countryCode, amountCents, false);
        }

        if (velocityCountEnabled && (recentCount + 1) > velocityCountThreshold) {
            appendRule(triggered, "VELOCITY_COUNT");
            primaryRule = "VELOCITY_COUNT";
            primaryReason = "Exceeded " + velocityCountThreshold + " txns in 60s TTL window (" + (recentCount + 1) + ")";
            riskScore += 45;
            shouldBlock = true;
        }

        if (velocitySumEnabled && (recentSumCents + amountCents) > velocitySumThreshold) {
            appendRule(triggered, "VELOCITY_SUM");
            if (primaryRule.isEmpty()) {
                primaryRule = "VELOCITY_SUM";
                primaryReason = "60s cumulative spend exceeded $" + (velocitySumThreshold / 100.0);
            }
            riskScore += 25;
            shouldFlag = true;
        }

        if (highAmountEnabled && amountCents >= highAmountThreshold) {
            appendRule(triggered, "HIGH_AMOUNT");
            if (primaryRule.isEmpty()) {
                primaryRule = "HIGH_AMOUNT";
                primaryReason = "Single payment exceeds high-value threshold";
            }
            riskScore += 28;
            shouldFlag = true;
        }

        if (highRiskMccEnabled && isHighRiskMcc == 1) {
            appendRule(triggered, "HIGH_RISK_MCC");
            if (primaryRule.isEmpty()) {
                primaryRule = "HIGH_RISK_MCC";
                primaryReason = "High-risk merchant category: " + categoryCode;
            }
            riskScore += 18;
            shouldFlag = true;
        }

        if (geoMismatchEnabled && !homeCountry.equalsIgnoreCase(countryCode)) {
            appendRule(triggered, "GEO_MISMATCH");
            if (primaryRule.isEmpty()) {
                primaryRule = "GEO_MISMATCH";
                primaryReason = "Cross-border mismatch: home=" + homeCountry + ", tx=" + countryCode;
            }
            riskScore += 22;
            shouldFlag = true;
        }

        if (riskScore > 100) {
            riskScore = 100;
        }

        if (criticalScoreEnabled && riskScore >= criticalScoreThreshold) {
            appendRule(triggered, "CRITICAL_SCORE");
            if (primaryRule.isEmpty()) {
                primaryRule = "CRITICAL_SCORE";
                primaryReason = "Composite risk score reached " + riskScore;
            }
            shouldBlock = true;
        }

        String decision;
        long newBalance = balanceCents;
        boolean createAlert = false;
        boolean doExport = false;

        if (shouldBlock) {
            decision = "BLOCKED";
            createAlert = true;
            doExport = true;
        } else if (balanceCents < amountCents) {
            decision = "DECLINED";
            appendRule(triggered, "INSUFFICIENT_FUNDS");
            primaryRule = "INSUFFICIENT_FUNDS";
            primaryReason = "Balance insufficient for payment";
        } else {
            newBalance = balanceCents - amountCents;
            voltQueueSQL(debitAccount, amountCents, accountId);
            voltQueueSQL(insertVelocity, txId + "-v", accountId, amountCents, countryCode, nowTs);
            if (shouldFlag) {
                decision = "FLAGGED";
                createAlert = true;
                doExport = true;
            } else {
                decision = "APPROVED";
            }
        }

        String rulesStr = triggered.toString();
        voltQueueSQL(insertTransaction, txId, accountId, merchantName, categoryCode, countryCode,
                amountCents, decision, riskScore, rulesStr, nowTs);

        if (createAlert) {
            String severity = "BLOCKED".equals(decision) ? "CRITICAL" : (riskScore >= 60 ? "HIGH" : "MEDIUM");
            voltQueueSQL(insertFraudAlert, txId + "-a", accountId, txId, severity,
                    primaryRule, primaryReason, amountCents, nowTs);
        }

        if (doExport) {
            voltQueueSQL(exportFraudEvent, txId + "-e", accountId, txId, decision, riskScore,
                    amountCents, countryCode, merchantName, rulesStr, nowTs);
        }

        // Final commit batch
        voltExecuteSQL(true);

        return buildResult(txId, decision, riskScore, rulesStr, newBalance,
                recentCount + ("BLOCKED".equals(decision) || "DECLINED".equals(decision) ? 0 : 1),
                recentSumCents + ("BLOCKED".equals(decision) || "DECLINED".equals(decision) ? 0 : amountCents),
                primaryReason, nowTs, accountId, merchantName, categoryCode, countryCode, amountCents, doExport);
    }

    private void appendRule(StringBuilder sb, String rule) {
        if (sb.length() > 0) sb.append(",");
        sb.append(rule);
    }

    private VoltTable buildResult(
            String txId, String decision, int riskScore, String rulesStr, long newBalance,
            long windowCount, long windowSum, String reason, TimestampType nowTs,
            long accountId, String merchantName, String categoryCode, String countryCode,
            long amountCents, boolean exported) {

        VoltTable result = new VoltTable(
            new VoltTable.ColumnInfo("tx_id", VoltType.STRING),
            new VoltTable.ColumnInfo("decision", VoltType.STRING),
            new VoltTable.ColumnInfo("risk_score", VoltType.INTEGER),
            new VoltTable.ColumnInfo("triggered_rules", VoltType.STRING),
            new VoltTable.ColumnInfo("new_balance_cents", VoltType.BIGINT),
            new VoltTable.ColumnInfo("window_tx_count", VoltType.BIGINT),
            new VoltTable.ColumnInfo("window_sum_cents", VoltType.BIGINT),
            new VoltTable.ColumnInfo("reason", VoltType.STRING),
            new VoltTable.ColumnInfo("exported", VoltType.TINYINT),
            new VoltTable.ColumnInfo("partition_key", VoltType.BIGINT)
        );
        result.addRow(txId, decision, riskScore, rulesStr, newBalance,
                windowCount, windowSum, reason, exported ? (byte) 1 : (byte) 0, accountId);
        return result;
    }
}
