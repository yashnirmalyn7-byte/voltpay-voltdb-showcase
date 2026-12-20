package com.voltpay.procs;

import org.voltdb.SQLStmt;
import org.voltdb.VoltProcedure;
import org.voltdb.VoltTable;

/**
 * Multi-Partition Read: GetRecentTransactions
 */
public class GetRecentTransactions extends VoltProcedure {

    public final SQLStmt query = new SQLStmt(
        "SELECT tx_id, account_id, counterparty_id, merchant_name, category_code, country_code, " +
        "       amount_cents, tx_type, decision, risk_score, triggered_rules, created_at " +
        "FROM transactions ORDER BY created_at DESC LIMIT 60;"
    );

    public VoltTable run() throws VoltAbortException {
        voltQueueSQL(query);
        return voltExecuteSQL(true)[0];
    }
}
