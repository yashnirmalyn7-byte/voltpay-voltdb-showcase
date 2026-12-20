package com.voltpay.procs;

import org.voltdb.SQLStmt;
import org.voltdb.VoltProcedure;
import org.voltdb.VoltTable;
import org.voltdb.types.TimestampType;

/**
 * Multi-Partition Replicated Table Update: ToggleFraudRule
 * Updates a replicated fraud_rules row across all partitions atomically with
 * zero downtime. Takes effect immediately on the very next ProcessPayment call.
 */
public class ToggleFraudRule extends VoltProcedure {

    public final SQLStmt updateRule = new SQLStmt(
        "UPDATE fraud_rules SET is_enabled = ?, threshold_value = ?, updated_at = ? WHERE rule_id = ?;"
    );

    public final SQLStmt fetchRule = new SQLStmt(
        "SELECT rule_id, rule_name, description, threshold_value, action, is_enabled " +
        "FROM fraud_rules WHERE rule_id = ?;"
    );

    public VoltTable run(String ruleId, byte isEnabled, long thresholdValue) throws VoltAbortException {
        TimestampType nowTs = new TimestampType(this.getTransactionTime());
        voltQueueSQL(updateRule, isEnabled, thresholdValue, nowTs, ruleId);
        voltQueueSQL(fetchRule, ruleId);
        VoltTable[] results = voltExecuteSQL(true);
        return results[1];
    }
}
