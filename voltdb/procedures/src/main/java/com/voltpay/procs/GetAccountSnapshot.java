package com.voltpay.procs;

import org.voltdb.SQLStmt;
import org.voltdb.VoltProcedure;
import org.voltdb.VoltTable;
import org.voltdb.types.TimestampType;

/**
 * Single-Partition Fast Read: GetAccountSnapshot
 * Reads account state, its materialized view summary, TTL window stats, and recent txns
 * from a SINGLE VoltDB partition with zero cross-node overhead.
 */
public class GetAccountSnapshot extends VoltProcedure {

    public final SQLStmt getAccount = new SQLStmt(
        "SELECT account_id, holder_name, email, tier, home_country, balance_cents, daily_limit_cents, status " +
        "FROM accounts WHERE account_id = ?;"
    );

    public final SQLStmt getSummary = new SQLStmt(
        "SELECT decision, tx_count, total_amount_cents FROM mv_account_summary WHERE account_id = ?;"
    );

    public final SQLStmt getVelocity = new SQLStmt(
        "SELECT COUNT(*) AS cnt, COALESCE(SUM(amount_cents), 0) AS sum_cents " +
        "FROM velocity_events WHERE account_id = ? AND event_ts >= ?;"
    );

    public final SQLStmt getRecentTx = new SQLStmt(
        "SELECT tx_id, merchant_name, category_code, country_code, amount_cents, tx_type, " +
        "       decision, risk_score, triggered_rules, created_at " +
        "FROM transactions WHERE account_id = ? ORDER BY created_at DESC LIMIT 20;"
    );

    public VoltTable[] run(long accountId) throws VoltAbortException {
        TimestampType windowStartTs = new TimestampType(this.getTransactionTime().getTime() - 60_000L);
        voltQueueSQL(getAccount, accountId);
        voltQueueSQL(getSummary, accountId);
        voltQueueSQL(getVelocity, accountId, windowStartTs);
        voltQueueSQL(getRecentTx, accountId);
        return voltExecuteSQL(true);
    }
}
