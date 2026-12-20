package com.voltpay.procs;

import org.voltdb.SQLStmt;
import org.voltdb.VoltProcedure;
import org.voltdb.VoltTable;

/**
 * Single-Partition helper: ResetAccountBalance (top-up / demo reset)
 */
public class ResetAccountBalance extends VoltProcedure {

    public final SQLStmt setBalance = new SQLStmt(
        "UPDATE accounts SET balance_cents = ?, status = 'ACTIVE' WHERE account_id = ?;"
    );

    public final SQLStmt getAccount = new SQLStmt(
        "SELECT account_id, balance_cents, status FROM accounts WHERE account_id = ?;"
    );

    public VoltTable run(long accountId, long balanceCents) throws VoltAbortException {
        if (balanceCents < 0) {
            throw new VoltAbortException("Balance cannot be negative.");
        }
        voltQueueSQL(setBalance, balanceCents, accountId);
        voltQueueSQL(getAccount, accountId);
        VoltTable[] res = voltExecuteSQL(true);
        return res[1];
    }
}
