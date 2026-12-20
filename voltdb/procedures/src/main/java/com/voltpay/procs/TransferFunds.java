package com.voltpay.procs;

import org.voltdb.SQLStmt;
import org.voltdb.VoltProcedure;
import org.voltdb.VoltTable;
import org.voltdb.VoltType;
import org.voltdb.types.TimestampType;

/**
 * Multi-Partition ACID Stored Procedure: TransferFunds
 *
 * Showcases:
 *  - Atomic cross-partition debit + credit with full serializable isolation
 *  - Strictly prevents double-spend, lost updates, or partial transfers
 *    even when source and destination accounts reside on different partitions!
 */
public class TransferFunds extends VoltProcedure {

    public final SQLStmt getAccount = new SQLStmt(
        "SELECT account_id, holder_name, home_country, balance_cents, status " +
        "FROM accounts WHERE account_id = ?;"
    );

    public final SQLStmt updateBalance = new SQLStmt(
        "UPDATE accounts SET balance_cents = balance_cents + ? WHERE account_id = ?;"
    );

    public final SQLStmt insertTx = new SQLStmt(
        "INSERT INTO transactions (" +
        "  tx_id, account_id, counterparty_id, merchant_name, category_code, country_code, " +
        "  amount_cents, tx_type, decision, risk_score, triggered_rules, latency_micros, created_at" +
        ") VALUES (?, ?, ?, ?, 'SAAS', ?, ?, ?, 'APPROVED', 0, '', 0, ?);"
    );

    public VoltTable run(long fromAccountId, long toAccountId, long amountCents, String txId)
            throws VoltAbortException {

        if (fromAccountId == toAccountId) {
            throw new VoltAbortException("Source and destination accounts must differ.");
        }
        if (amountCents <= 0) {
            throw new VoltAbortException("Transfer amount must be positive.");
        }

        TimestampType nowTs = new TimestampType(this.getTransactionTime());

        voltQueueSQL(getAccount, EXPECT_ZERO_OR_ONE_ROW, fromAccountId);
        voltQueueSQL(getAccount, EXPECT_ZERO_OR_ONE_ROW, toAccountId);
        VoltTable[] accounts = voltExecuteSQL();

        if (accounts[0].getRowCount() == 0) {
            throw new VoltAbortException("Source account not found: " + fromAccountId);
        }
        if (accounts[1].getRowCount() == 0) {
            throw new VoltAbortException("Destination account not found: " + toAccountId);
        }

        accounts[0].advanceRow();
        accounts[1].advanceRow();

        long fromBal = accounts[0].getLong("balance_cents");
        String fromName = accounts[0].getString("holder_name");
        String fromCountry = accounts[0].getString("home_country");
        long toBal = accounts[1].getLong("balance_cents");
        String toName = accounts[1].getString("holder_name");
        String toCountry = accounts[1].getString("home_country");

        if (fromBal < amountCents) {
            throw new VoltAbortException("Insufficient balance on account " + fromAccountId);
        }

        // Atomic debit + credit across partitions in a single ACID transaction
        voltQueueSQL(updateBalance, -amountCents, fromAccountId);
        voltQueueSQL(updateBalance, amountCents, toAccountId);
        voltQueueSQL(insertTx, txId + "-out", fromAccountId, toAccountId, "Transfer to " + toName,
                fromCountry, amountCents, "TRANSFER_OUT", nowTs);
        voltQueueSQL(insertTx, txId + "-in", toAccountId, fromAccountId, "Transfer from " + fromName,
                toCountry, amountCents, "TRANSFER_IN", nowTs);
        voltExecuteSQL(true);

        VoltTable result = new VoltTable(
            new VoltTable.ColumnInfo("tx_id", VoltType.STRING),
            new VoltTable.ColumnInfo("from_account_id", VoltType.BIGINT),
            new VoltTable.ColumnInfo("to_account_id", VoltType.BIGINT),
            new VoltTable.ColumnInfo("from_new_balance_cents", VoltType.BIGINT),
            new VoltTable.ColumnInfo("to_new_balance_cents", VoltType.BIGINT),
            new VoltTable.ColumnInfo("amount_cents", VoltType.BIGINT)
        );
        result.addRow(txId, fromAccountId, toAccountId, fromBal - amountCents, toBal + amountCents, amountCents);
        return result;
    }
}
