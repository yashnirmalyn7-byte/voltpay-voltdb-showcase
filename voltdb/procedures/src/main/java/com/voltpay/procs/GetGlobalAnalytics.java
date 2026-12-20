package com.voltpay.procs;

import org.voltdb.SQLStmt;
import org.voltdb.VoltProcedure;
import org.voltdb.VoltTable;

/**
 * Multi-Partition Analytics Read: GetGlobalAnalytics
 * Reads inline Materialized Views (mv_account_summary, mv_category_stats, mv_alert_summary),
 * all accounts, replicated fraud rules, and live TTL table row count in one round trip.
 */
public class GetGlobalAnalytics extends VoltProcedure {

    public final SQLStmt allAccounts = new SQLStmt(
        "SELECT account_id, holder_name, email, tier, home_country, balance_cents, daily_limit_cents, status " +
        "FROM accounts ORDER BY account_id;"
    );

    public final SQLStmt categoryStats = new SQLStmt(
        "SELECT category_code, decision, tx_count, total_amount_cents FROM mv_category_stats;"
    );

    public final SQLStmt alertSummary = new SQLStmt(
        "SELECT severity, rule_id, alert_count, total_amount_cents FROM mv_alert_summary;"
    );

    public final SQLStmt fraudRules = new SQLStmt(
        "SELECT rule_id, rule_name, description, threshold_value, action, is_enabled " +
        "FROM fraud_rules ORDER BY rule_id;"
    );

    public final SQLStmt ttlCount = new SQLStmt(
        "SELECT COUNT(*) AS active_ttl_rows FROM velocity_events;"
    );

    public final SQLStmt categories = new SQLStmt(
        "SELECT category_code, display_name, is_high_risk, risk_score_base " +
        "FROM merchant_categories ORDER BY category_code;"
    );

    public final SQLStmt decisionTotals = new SQLStmt(
        "SELECT decision, SUM(tx_count) AS tx_count, SUM(total_amount_cents) AS total_amount_cents " +
        "FROM mv_account_summary GROUP BY decision;"
    );

    public VoltTable[] run() throws VoltAbortException {
        voltQueueSQL(allAccounts);
        voltQueueSQL(categoryStats);
        voltQueueSQL(alertSummary);
        voltQueueSQL(fraudRules);
        voltQueueSQL(ttlCount);
        voltQueueSQL(categories);
        voltQueueSQL(decisionTotals);
        return voltExecuteSQL(true);
    }
}
