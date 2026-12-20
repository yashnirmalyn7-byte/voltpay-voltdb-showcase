package com.voltpay.service;

import com.voltpay.model.Models.*;

public interface PaymentEngine {

    EngineStatus getStatus();

    ClusterStatusPayload getClusterStatus();

    OverviewPayload getOverview();

    AccountSnapshot getAccountSnapshot(long accountId);

    PaymentResult processPayment(PaymentRequest request);

    TransferResult transferFunds(TransferRequest request);

    FraudRuleView updateRule(String ruleId, RuleUpdateRequest request);

    AccountView resetBalance(TopUpRequest request);

    BenchmarkResult runBenchmark(BenchmarkRequest request);

    SqlQueryResult runSqlQuery(SqlQueryRequest request);

    default void close() {}
}
