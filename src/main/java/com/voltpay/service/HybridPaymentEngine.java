package com.voltpay.service;

import com.voltpay.config.AppConfig;
import com.voltpay.model.Models.*;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedDeque;

/**
 * Automatically connects to a live VoltDB cluster (single-node or multi-node HA)
 * if available; otherwise falls back gracefully to DemoPaymentEngine. Also bridges
 * fraud events to EventStreamBridge (Kafka + Webhook) and retains benchmark history.
 */
public class HybridPaymentEngine implements PaymentEngine {

    private final AppConfig config;
    private volatile PaymentEngine active;
    private volatile VoltDbPaymentEngine liveEngine;
    private final DemoPaymentEngine demoEngine;
    private final EventStreamBridge streamBridge;
    private final ConcurrentLinkedDeque<BenchmarkResult> benchmarkHistory = new ConcurrentLinkedDeque<>();

    public HybridPaymentEngine(AppConfig config) {
        this.config = config;
        this.demoEngine = new DemoPaymentEngine(config);
        this.streamBridge = new EventStreamBridge(config);

        if (config.forceDemo()) {
            this.active = this.demoEngine;
            System.out.println("ℹ DEMO_MODE=true — starting in Demo Simulator mode.");
        } else {
            tryConnectVoltDb(false);
        }
    }

    public synchronized EngineStatus tryConnectVoltDb(boolean throwOnFail) {
        try {
            VoltDbPaymentEngine candidate = new VoltDbPaymentEngine(config);
            if (this.liveEngine != null) {
                this.liveEngine.close();
            }
            this.liveEngine = candidate;
            this.active = candidate;
            EngineStatus st = candidate.getStatus();
            System.out.println("✔ Connected to live VoltDB " + st.voltVersion() + " " + st.voltEdition()
                    + " at " + config.voltHosts());
            return st;
        } catch (Exception e) {
            this.active = this.demoEngine;
            System.out.println("ℹ VoltDB not reachable at " + config.voltHosts()
                    + " — running in Demo Simulator mode. (" + e.getMessage() + ")");
            if (throwOnFail) {
                throw new RuntimeException("Could not connect to VoltDB at " + config.voltHosts()
                        + ". Start Docker with `docker compose up -d && ./voltdb/init-db.sh`.");
            }
            return demoEngine.getStatus();
        }
    }

    public synchronized EngineStatus switchToDemo() {
        this.active = this.demoEngine;
        return this.demoEngine.getStatus();
    }

    public EventStreamBridge streams() {
        return streamBridge;
    }

    public List<BenchmarkResult> getBenchmarkHistory() {
        return new ArrayList<>(benchmarkHistory);
    }

    @Override public EngineStatus getStatus() { return active.getStatus(); }
    @Override public ClusterStatusPayload getClusterStatus() { return active.getClusterStatus(); }
    @Override public OverviewPayload getOverview() { return active.getOverview(); }
    @Override public AccountSnapshot getAccountSnapshot(long accountId) { return active.getAccountSnapshot(accountId); }

    @Override
    public PaymentResult processPayment(PaymentRequest request) {
        PaymentResult res = active.processPayment(request);
        streamBridge.publishFraudEvent(res, request, active.getStatus().mode());
        return res;
    }

    @Override public TransferResult transferFunds(TransferRequest request) { return active.transferFunds(request); }
    @Override public FraudRuleView updateRule(String ruleId, RuleUpdateRequest request) { return active.updateRule(ruleId, request); }
    @Override public AccountView resetBalance(TopUpRequest request) { return active.resetBalance(request); }

    @Override
    public BenchmarkResult runBenchmark(BenchmarkRequest request) {
        BenchmarkResult res = active.runBenchmark(request);
        benchmarkHistory.addFirst(res);
        while (benchmarkHistory.size() > 15) {
            benchmarkHistory.pollLast();
        }
        return res;
    }

    @Override public SqlQueryResult runSqlQuery(SqlQueryRequest request) { return active.runSqlQuery(request); }

    @Override
    public void close() {
        streamBridge.close();
        if (liveEngine != null) liveEngine.close();
        demoEngine.close();
    }
}
