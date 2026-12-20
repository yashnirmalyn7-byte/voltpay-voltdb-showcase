package com.voltpay.procs;

import org.voltdb.SQLStmt;
import org.voltdb.VoltProcedure;
import org.voltdb.VoltTable;

/**
 * Multi-Partition Read: GetRecentAlerts
 */
public class GetRecentAlerts extends VoltProcedure {

    public final SQLStmt query = new SQLStmt(
        "SELECT alert_id, account_id, tx_id, severity, rule_id, reason, amount_cents, status, created_at " +
        "FROM fraud_alerts ORDER BY created_at DESC LIMIT 50;"
    );

    public VoltTable run() throws VoltAbortException {
        voltQueueSQL(query);
        return voltExecuteSQL(true)[0];
    }
}
