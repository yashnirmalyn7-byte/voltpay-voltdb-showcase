package com.voltpay.service;

import com.voltpay.config.AppConfig;
import com.voltpay.model.Models.*;
import com.voltpay.util.SeedData;
import org.voltdb.VoltTable;
import org.voltdb.VoltType;
import org.voltdb.client.Client;
import org.voltdb.client.ClientConfig;
import org.voltdb.client.ClientFactory;
import org.voltdb.client.ClientResponse;
import org.voltdb.client.ProcedureCallback;
import org.voltdb.types.TimestampType;

import java.io.IOException;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Stream;

/**
 * Real VoltDB client engine powered by org.voltdb:voltdbclient binary wire protocol.
 * Executes native single-partition and multi-partition Java stored procedures,
 * supports true async pipelined benchmarks via ProcedureCallback, runs @AdHoc SQL,
 * and tails CSV files emitted by VoltDB's fraud_export target.
 */
public class VoltDbPaymentEngine implements PaymentEngine {

    private final AppConfig config;
    private final Client client;
    private final long startedAtMs = System.currentTimeMillis();
    private final AtomicLong txSeq = new AtomicLong(System.currentTimeMillis() % 1_000_000);
    private final AtomicLong totalLatencyMicros = new AtomicLong(0);
    private final AtomicLong measuredCalls = new AtomicLong(0);
    private final Path exportDir = Paths.get("voltdb", "export");
    private volatile String cachedVersion = "Unknown";
    private volatile String cachedEdition = "VoltDB";

    public VoltDbPaymentEngine(AppConfig config) throws IOException {
        this.config = config;
        ClientConfig cfg = new ClientConfig();
        cfg.setProcedureCallTimeout(10_000);
        cfg.setConnectionResponseTimeout(5_000);
        cfg.setTopologyChangeAware(true);
        Client c = ClientFactory.createClient(cfg);
        int connectedCount = 0;
        IOException lastError = null;
        for (String endpoint : config.voltHosts().split(",")) {
            String trimmed = endpoint.trim();
            if (trimmed.isEmpty()) continue;
            String[] hp = trimmed.split(":");
            String host = hp[0].trim();
            int port = hp.length > 1 ? Integer.parseInt(hp[1].trim()) : config.voltPort();
            try {
                c.createConnection(host, port);
                connectedCount++;
            } catch (IOException e) {
                lastError = e;
            }
        }
        if (connectedCount == 0) {
            try { c.close(); } catch (InterruptedException ignored) { Thread.currentThread().interrupt(); }
            throw lastError != null ? lastError : new IOException("No VoltDB hosts reachable: " + config.voltHosts());
        }
        this.client = c;
        refreshServerInfo();
    }

    private void refreshServerInfo() {
        try {
            ClientResponse resp = client.callProcedure("@SystemInformation", "OVERVIEW");
            if (resp.getStatus() == ClientResponse.SUCCESS && resp.getResults().length > 0) {
                VoltTable t = resp.getResults()[0];
                while (t.advanceRow()) {
                    String k = t.getString("KEY");
                    String v = t.getString("VALUE");
                    if ("VERSION".equals(k) && v != null && !v.isBlank()) cachedVersion = v;
                    if ("EDITION".equals(k) && v != null && !v.isBlank()) cachedEdition = v;
                }
            }
        } catch (Exception ignored) {}
    }

    @Override
    public EngineStatus getStatus() {
        boolean alive = false;
        try {
            ClientResponse resp = client.callProcedure("@Ping");
            alive = resp.getStatus() == ClientResponse.SUCCESS;
        } catch (Exception ignored) {
            alive = false;
        }
        return new EngineStatus(
                "VOLTDB_LIVE",
                alive,
                config.voltHost(),
                config.voltPort(),
                config.partitionCount(),
                config.ttlSeconds(),
                alive
                        ? "Connected to live VoltDB " + cachedVersion + " " + cachedEdition + " (" + config.voltHosts() + ")."
                        : "VoltDB connection lost.",
                (System.currentTimeMillis() - startedAtMs) / 1000L,
                cachedVersion,
                cachedEdition
        );
    }

    @Override
    public ClusterStatusPayload getClusterStatus() {
        Map<Integer, Map<String, String>> byHost = new TreeMap<>();
        int kfactor = 0;
        int sitesPerHost = config.partitionCount();
        try {
            ClientResponse ov = client.callProcedure("@SystemInformation", "OVERVIEW");
            if (ov.getStatus() == ClientResponse.SUCCESS && ov.getResults().length > 0) {
                VoltTable t = ov.getResults()[0];
                while (t.advanceRow()) {
                    int hid = (int) t.getLong("HOST_ID");
                    byHost.computeIfAbsent(hid, k -> new HashMap<>())
                            .put(t.getString("KEY"), t.getString("VALUE"));
                }
            }
            ClientResponse dep = client.callProcedure("@SystemInformation", "DEPLOYMENT");
            if (dep.getStatus() == ClientResponse.SUCCESS && dep.getResults().length > 0) {
                VoltTable t = dep.getResults()[0];
                while (t.advanceRow()) {
                    String prop = t.getString("PROPERTY");
                    String val = t.getString("VALUE");
                    if ("kfactor".equalsIgnoreCase(prop)) kfactor = parseIntSafe(val, 0);
                    if ("sitesperhost".equalsIgnoreCase(prop)) sitesPerHost = parseIntSafe(val, sitesPerHost);
                }
            }
        } catch (Exception ignored) {}

        List<ClusterNodeView> nodes = new ArrayList<>();
        for (Map.Entry<Integer, Map<String, String>> e : byHost.entrySet()) {
            Map<String, String> m = e.getValue();
            String ver = m.getOrDefault("VERSION", cachedVersion);
            String ed = m.getOrDefault("EDITION", cachedEdition);
            cachedVersion = ver;
            cachedEdition = ed;
            nodes.add(new ClusterNodeView(
                    e.getKey(),
                    m.getOrDefault("HOSTNAME", "voltdb-node-" + e.getKey()),
                    m.getOrDefault("IPADDRESS", "127.0.0.1"),
                    parseIntSafe(m.get("CLIENTPORT"), config.voltPort()),
                    ver, ed, sitesPerHost, "UP"
            ));
        }
        int hostCount = Math.max(1, nodes.size());
        int totalPartitions = Math.max(1, (hostCount * sitesPerHost) / (kfactor + 1));
        String summary = kfactor >= 1
                ? "HA ACTIVE (kfactor=" + kfactor + "): " + hostCount + " live nodes, " + totalPartitions
                  + " partitions replicated " + (kfactor + 1) + "×. Survives " + kfactor + " node crash with zero downtime."
                : "Single-node dev mode (kfactor=0). Switch to docker-compose.ha.yml for a 3-node kfactor=1 HA cluster.";
        return new ClusterStatusPayload(
                "VOLTDB_LIVE", cachedVersion, cachedEdition, hostCount, kfactor,
                sitesPerHost, totalPartitions, summary, nodes
        );
    }

    private static int parseIntSafe(String s, int fallback) {
        if (s == null || s.isBlank()) return fallback;
        try { return Integer.parseInt(s.trim()); } catch (NumberFormatException e) { return fallback; }
    }

    @Override
    public PaymentResult processPayment(PaymentRequest req) {
        String txId = "VTX-" + txSeq.incrementAndGet();
        long t0 = System.nanoTime();
        try {
            ClientResponse resp = client.callProcedure(
                    "ProcessPayment",
                    req.accountId(),
                    txId,
                    req.merchantName(),
                    req.categoryCode(),
                    req.countryCode(),
                    req.amountCents()
            );
            long latMicros = (System.nanoTime() - t0) / 1000L;
            totalLatencyMicros.addAndGet(latMicros);
            measuredCalls.incrementAndGet();

            if (resp.getStatus() != ClientResponse.SUCCESS) {
                throw new RuntimeException("VoltDB rejected ProcessPayment: " + resp.getStatusString());
            }
            VoltTable t = resp.getResults()[0];
            t.advanceRow();
            long partitionKey = t.getLong("partition_key");
            return new PaymentResult(
                    t.getString("tx_id"),
                    partitionKey,
                    t.getString("decision"),
                    (int) t.getLong("risk_score"),
                    t.getString("triggered_rules"),
                    t.getLong("new_balance_cents"),
                    t.getLong("window_tx_count"),
                    t.getLong("window_sum_cents"),
                    t.getString("reason"),
                    t.getLong("exported") == 1,
                    SeedData.partitionFor(partitionKey, config.partitionCount()),
                    latMicros,
                    "SINGLE_PARTITION_ACID"
            );
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new RuntimeException("VoltDB ProcessPayment error: " + e.getMessage(), e);
        }
    }

    @Override
    public TransferResult transferFunds(TransferRequest req) {
        String txId = "VTR-" + txSeq.incrementAndGet();
        long t0 = System.nanoTime();
        try {
            ClientResponse resp = client.callProcedure(
                    "TransferFunds",
                    req.fromAccountId(),
                    req.toAccountId(),
                    req.amountCents(),
                    txId
            );
            long latMicros = (System.nanoTime() - t0) / 1000L;
            if (resp.getStatus() != ClientResponse.SUCCESS) {
                throw new RuntimeException("VoltDB rejected TransferFunds: " + resp.getStatusString());
            }
            VoltTable t = resp.getResults()[0];
            t.advanceRow();
            int fromPid = SeedData.partitionFor(req.fromAccountId(), config.partitionCount());
            int toPid = SeedData.partitionFor(req.toAccountId(), config.partitionCount());
            return new TransferResult(
                    t.getString("tx_id"),
                    t.getLong("from_account_id"),
                    t.getLong("to_account_id"),
                    t.getLong("from_new_balance_cents"),
                    t.getLong("to_new_balance_cents"),
                    t.getLong("amount_cents"),
                    fromPid,
                    toPid,
                    fromPid != toPid,
                    latMicros,
                    fromPid != toPid ? "MULTI_PARTITION_ACID" : "SINGLE_PARTITION_ACID"
            );
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new RuntimeException("VoltDB TransferFunds error: " + e.getMessage(), e);
        }
    }

    @Override
    public FraudRuleView updateRule(String ruleId, RuleUpdateRequest req) {
        try {
            ClientResponse resp = client.callProcedure(
                    "ToggleFraudRule",
                    ruleId,
                    req.enabled() ? (byte) 1 : (byte) 0,
                    req.thresholdValue()
            );
            if (resp.getStatus() != ClientResponse.SUCCESS) {
                throw new RuntimeException(resp.getStatusString());
            }
            VoltTable t = resp.getResults()[0];
            if (!t.advanceRow()) {
                throw new IllegalArgumentException("Rule not found: " + ruleId);
            }
            return new FraudRuleView(
                    t.getString("rule_id"),
                    t.getString("rule_name"),
                    t.getString("description"),
                    t.getLong("threshold_value"),
                    t.getString("action"),
                    t.getLong("is_enabled") == 1
            );
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new RuntimeException("VoltDB ToggleFraudRule error: " + e.getMessage(), e);
        }
    }

    @Override
    public AccountView resetBalance(TopUpRequest req) {
        try {
            ClientResponse resp = client.callProcedure("ResetAccountBalance", req.accountId(), req.balanceCents());
            if (resp.getStatus() != ClientResponse.SUCCESS) {
                throw new RuntimeException(resp.getStatusString());
            }
            return getAccountSnapshot(req.accountId()).account();
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new RuntimeException("VoltDB ResetAccountBalance error: " + e.getMessage(), e);
        }
    }

    @Override
    public AccountSnapshot getAccountSnapshot(long accountId) {
        try {
            ClientResponse resp = client.callProcedure("GetAccountSnapshot", accountId);
            if (resp.getStatus() != ClientResponse.SUCCESS) {
                throw new RuntimeException(resp.getStatusString());
            }
            VoltTable[] res = resp.getResults();
            VoltTable accTbl = res[0];
            if (!accTbl.advanceRow()) {
                throw new IllegalArgumentException("Account not found: " + accountId);
            }
            AccountView acct = readAccount(accTbl);

            Map<String, Long> decCounts = new LinkedHashMap<>();
            Map<String, Long> decVolumes = new LinkedHashMap<>();
            VoltTable sumTbl = res[1];
            while (sumTbl.advanceRow()) {
                String dec = sumTbl.getString("decision");
                decCounts.put(dec, sumTbl.getLong("tx_count"));
                decVolumes.put(dec, sumTbl.getLong("total_amount_cents"));
            }

            VoltTable velTbl = res[2];
            velTbl.advanceRow();
            long wCnt = velTbl.getLong("cnt");
            long wSum = velTbl.getLong("sum_cents");

            List<TransactionView> recent = new ArrayList<>();
            VoltTable txTbl = res[3];
            while (txTbl.advanceRow()) {
                recent.add(new TransactionView(
                        txTbl.getString("tx_id"),
                        accountId,
                        null,
                        txTbl.getString("merchant_name"),
                        txTbl.getString("category_code"),
                        txTbl.getString("country_code"),
                        txTbl.getLong("amount_cents"),
                        txTbl.getString("tx_type"),
                        txTbl.getString("decision"),
                        (int) txTbl.getLong("risk_score"),
                        txTbl.getString("triggered_rules"),
                        0,
                        toMillis(txTbl.getTimestampAsTimestamp("created_at")),
                        acct.partitionId()
                ));
            }
            return new AccountSnapshot(acct, decCounts, decVolumes, wCnt, wSum, recent);
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new RuntimeException("VoltDB GetAccountSnapshot error: " + e.getMessage(), e);
        }
    }

    @Override
    public OverviewPayload getOverview() {
        try {
            ClientResponse analyticsResp = client.callProcedure("GetGlobalAnalytics");
            ClientResponse txResp = client.callProcedure("GetRecentTransactions");
            ClientResponse alertResp = client.callProcedure("GetRecentAlerts");
            if (analyticsResp.getStatus() != ClientResponse.SUCCESS) {
                throw new RuntimeException(analyticsResp.getStatusString());
            }

            VoltTable[] r = analyticsResp.getResults();
            List<AccountView> accounts = new ArrayList<>();
            while (r[0].advanceRow()) {
                accounts.add(readAccount(r[0]));
            }

            List<CategoryStatView> catStats = new ArrayList<>();
            while (r[1].advanceRow()) {
                catStats.add(new CategoryStatView(
                        r[1].getString("category_code"),
                        r[1].getString("decision"),
                        r[1].getLong("tx_count"),
                        r[1].getLong("total_amount_cents")
                ));
            }
            catStats.sort(Comparator.comparingLong(CategoryStatView::totalAmountCents).reversed());

            List<AlertStatView> alertStats = new ArrayList<>();
            while (r[2].advanceRow()) {
                alertStats.add(new AlertStatView(
                        r[2].getString("severity"),
                        r[2].getString("rule_id"),
                        r[2].getLong("alert_count"),
                        r[2].getLong("total_amount_cents")
                ));
            }

            List<FraudRuleView> rules = new ArrayList<>();
            while (r[3].advanceRow()) {
                rules.add(new FraudRuleView(
                        r[3].getString("rule_id"),
                        r[3].getString("rule_name"),
                        r[3].getString("description"),
                        r[3].getLong("threshold_value"),
                        r[3].getString("action"),
                        r[3].getLong("is_enabled") == 1
                ));
            }

            long activeTtlRows = 0;
            if (r[4].advanceRow()) {
                activeTtlRows = r[4].getLong("active_ttl_rows");
            }

            List<CategoryView> categories = new ArrayList<>();
            while (r[5].advanceRow()) {
                categories.add(new CategoryView(
                        r[5].getString("category_code"),
                        r[5].getString("display_name"),
                        r[5].getLong("is_high_risk") == 1,
                        (int) r[5].getLong("risk_score_base")
                ));
            }

            long approved = 0, flagged = 0, blocked = 0, declined = 0, totalVol = 0, totalTx = 0;
            while (r[6].advanceRow()) {
                String dec = r[6].getString("decision");
                long cnt = r[6].getLong("tx_count");
                long vol = r[6].getLong("total_amount_cents");
                totalTx += cnt;
                totalVol += vol;
                switch (dec) {
                    case "APPROVED" -> approved += cnt;
                    case "FLAGGED"  -> flagged += cnt;
                    case "BLOCKED"  -> blocked += cnt;
                    default         -> declined += cnt;
                }
            }

            List<TransactionView> recentTx = new ArrayList<>();
            if (txResp.getStatus() == ClientResponse.SUCCESS) {
                VoltTable t = txResp.getResults()[0];
                while (t.advanceRow()) {
                    long acctId = t.getLong("account_id");
                    long cp = t.getLong("counterparty_id");
                    Long cpObj = t.wasNull() ? null : cp;
                    recentTx.add(new TransactionView(
                            t.getString("tx_id"),
                            acctId,
                            cpObj,
                            t.getString("merchant_name"),
                            t.getString("category_code"),
                            t.getString("country_code"),
                            t.getLong("amount_cents"),
                            t.getString("tx_type"),
                            t.getString("decision"),
                            (int) t.getLong("risk_score"),
                            t.getString("triggered_rules"),
                            0,
                            toMillis(t.getTimestampAsTimestamp("created_at")),
                            SeedData.partitionFor(acctId, config.partitionCount())
                    ));
                }
            }

            List<FraudAlertView> recentAlerts = new ArrayList<>();
            if (alertResp.getStatus() == ClientResponse.SUCCESS) {
                VoltTable t = alertResp.getResults()[0];
                while (t.advanceRow()) {
                    recentAlerts.add(new FraudAlertView(
                            t.getString("alert_id"),
                            t.getLong("account_id"),
                            t.getString("tx_id"),
                            t.getString("severity"),
                            t.getString("rule_id"),
                            t.getString("reason"),
                            t.getLong("amount_cents"),
                            t.getString("status"),
                            toMillis(t.getTimestampAsTimestamp("created_at"))
                    ));
                }
            }

            int pCount = Math.max(1, config.partitionCount());
            long[] pTx = new long[pCount];
            long[] pApp = new long[pCount];
            long[] pFlag = new long[pCount];
            long[] pBlk = new long[pCount];
            long[] pAcct = new long[pCount];
            for (AccountView a : accounts) pAcct[a.partitionId()]++;
            for (TransactionView tx : recentTx) {
                pTx[tx.partitionId()]++;
                if ("APPROVED".equals(tx.decision())) pApp[tx.partitionId()]++;
                else if ("FLAGGED".equals(tx.decision())) pFlag[tx.partitionId()]++;
                else if ("BLOCKED".equals(tx.decision())) pBlk[tx.partitionId()]++;
            }
            List<PartitionStatView> partStats = new ArrayList<>();
            for (int i = 0; i < pCount; i++) {
                partStats.add(new PartitionStatView(i, pTx[i], pApp[i], pFlag[i], pBlk[i], pAcct[i], 0));
            }

            List<ExportEventView> exports = readExportCsvFiles();
            List<VelocityRowView> ttlRows = readTtlSamples();
            long calls = measuredCalls.get();
            double avgLat = calls == 0 ? 0.0 : (double) totalLatencyMicros.get() / calls;

            return new OverviewPayload(
                    getStatus(), totalTx, approved, flagged, blocked, declined,
                    totalVol, activeTtlRows, exports.size(), avgLat,
                    accounts, categories, rules, catStats, alertStats, partStats,
                    recentTx, recentAlerts, exports, ttlRows
            );
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new RuntimeException("VoltDB overview query failed: " + e.getMessage(), e);
        }
    }

    @Override
    public BenchmarkResult runBenchmark(BenchmarkRequest req) {
        int count = Math.min(Math.max(req.count(), 10), 25_000);
        int fraudPct = req.effectiveFraudPercent();
        int transferPct = req.effectiveTransferPercent();
        int targetTps = req.effectiveTargetTps();

        List<Long> acctIds = List.of(1001L, 1002L, 1003L, 1004L, 1005L, 1006L, 1007L, 1008L);
        final int buckets = 10;
        long[] bCount = new long[buckets];
        long[] bLatNs = new long[buckets];
        Object bucketLock = new Object();

        List<Long> latenciesNs = Collections.synchronizedList(new ArrayList<>(count));
        Map<Integer, Long> partDist = new ConcurrentHashMap<>();
        AtomicInteger succeeded = new AtomicInteger();
        AtomicInteger failed = new AtomicInteger();
        AtomicInteger approved = new AtomicInteger();
        AtomicInteger flagged = new AtomicInteger();
        AtomicInteger blocked = new AtomicInteger();
        AtomicInteger declined = new AtomicInteger();
        AtomicInteger transfers = new AtomicInteger();

        CountDownLatch latch = new CountDownLatch(count);
        long startAll = System.nanoTime();
        ThreadLocalRandom rng = ThreadLocalRandom.current();

        // True VoltDB async pipelined fire-and-callback benchmark!
        for (int i = 0; i < count; i++) {
            final int idx = i;
            final int bucketIdx = Math.min(buckets - 1, (int) ((idx * (long) buckets) / count));
            if (targetTps > 0 && idx > 0) {
                long expectedNs = (long) (idx * (1_000_000_000.0 / targetTps));
                long diffNs = expectedNs - (System.nanoTime() - startAll);
                if (diffNs > 1_000_000L) {
                    try { Thread.sleep(diffNs / 1_000_000L); } catch (InterruptedException ignored) { Thread.currentThread().interrupt(); }
                }
            }

            final long t0 = System.nanoTime();
            boolean isTransfer = transferPct > 0 && rng.nextInt(100) < transferPct;
            if (isTransfer) {
                long fromId = acctIds.get(i % acctIds.size());
                long toId = acctIds.get((i + 1) % acctIds.size());
                String txId = "BMT-" + txSeq.incrementAndGet();
                long amt = 500L + rng.nextLong(3_000L);
                try {
                    client.callProcedure(new ProcedureCallback() {
                        @Override
                        public void clientCallback(ClientResponse response) {
                            try {
                                long lat = System.nanoTime() - t0;
                                latenciesNs.add(lat);
                                synchronized (bucketLock) { bCount[bucketIdx]++; bLatNs[bucketIdx] += lat; }
                                if (response.getStatus() == ClientResponse.SUCCESS) {
                                    succeeded.incrementAndGet();
                                    transfers.incrementAndGet();
                                    approved.incrementAndGet();
                                    partDist.merge(SeedData.partitionFor(fromId, config.partitionCount()), 1L, Long::sum);
                                } else {
                                    failed.incrementAndGet();
                                }
                            } finally {
                                latch.countDown();
                            }
                        }
                    }, "TransferFunds", fromId, toId, amt, txId);
                } catch (Exception e) {
                    failed.incrementAndGet();
                    latch.countDown();
                }
                continue;
            }

            long accountId = acctIds.get(i % acctIds.size());
            boolean risky = fraudPct > 0 && rng.nextInt(100) < fraudPct;
            int mIdx = risky ? (4 + rng.nextInt(4)) : (i % 4);
            String merchant = SeedData.SAMPLE_MERCHANTS[mIdx];
            String cat = SeedData.SAMPLE_CATEGORIES[mIdx];
            String country = (risky && rng.nextBoolean())
                    ? SeedData.SAMPLE_COUNTRIES[rng.nextInt(SeedData.SAMPLE_COUNTRIES.length)]
                    : "US";
            long amount = risky ? (260_000L + rng.nextLong(150_000L)) : (1_500L + rng.nextLong(25_000L));
            String txId = "BM-" + txSeq.incrementAndGet();

            try {
                client.callProcedure(new ProcedureCallback() {
                    @Override
                    public void clientCallback(ClientResponse response) {
                        try {
                            long lat = System.nanoTime() - t0;
                            latenciesNs.add(lat);
                            synchronized (bucketLock) { bCount[bucketIdx]++; bLatNs[bucketIdx] += lat; }
                            if (response.getStatus() == ClientResponse.SUCCESS) {
                                succeeded.incrementAndGet();
                                VoltTable tbl = response.getResults()[0];
                                tbl.advanceRow();
                                String dec = tbl.getString("decision");
                                partDist.merge(SeedData.partitionFor(accountId, config.partitionCount()), 1L, Long::sum);
                                switch (dec) {
                                    case "APPROVED" -> approved.incrementAndGet();
                                    case "FLAGGED"  -> flagged.incrementAndGet();
                                    case "BLOCKED"  -> blocked.incrementAndGet();
                                    default         -> declined.incrementAndGet();
                                }
                            } else {
                                failed.incrementAndGet();
                            }
                        } finally {
                            latch.countDown();
                        }
                    }
                }, "ProcessPayment", accountId, txId, merchant, cat, country, amount);
            } catch (Exception e) {
                failed.incrementAndGet();
                latch.countDown();
            }
        }

        try {
            client.drain();
            latch.await(90, TimeUnit.SECONDS);
        } catch (Exception ignored) {
            Thread.currentThread().interrupt();
        }

        long elapsedMs = Math.max(1, (System.nanoTime() - startAll) / 1_000_000L);
        List<Long> sorted = new ArrayList<>(latenciesNs);
        Collections.sort(sorted);
        double avgMs = sorted.isEmpty() ? 0 : sorted.stream().mapToLong(Long::longValue).average().orElse(0) / 1_000_000.0;
        double maxMs = sorted.isEmpty() ? 0 : sorted.get(sorted.size() - 1) / 1_000_000.0;
        double bucketDurSec = Math.max(0.001, (elapsedMs / 1000.0) / buckets);
        List<ThroughputPoint> series = new ArrayList<>(buckets);
        for (int b = 0; b < buckets; b++) {
            double bAvgMs = bCount[b] == 0 ? 0 : (bLatNs[b] / (double) bCount[b]) / 1_000_000.0;
            series.add(new ThroughputPoint(b + 1, (long) (((b + 1) * elapsedMs) / (double) buckets),
                    bCount[b] / bucketDurSec, (int) bCount[b], bAvgMs));
        }

        return new BenchmarkResult(
                "VRUN-" + System.currentTimeMillis() % 100000,
                System.currentTimeMillis(),
                "VOLTDB_LIVE", count, req.concurrency(), fraudPct, transferPct,
                succeeded.get(), failed.get(),
                approved.get(), flagged.get(), blocked.get(), declined.get(), transfers.get(),
                elapsedMs, succeeded.get() / (elapsedMs / 1000.0),
                avgMs, percentileMs(sorted, 0.50), percentileMs(sorted, 0.75),
                percentileMs(sorted, 0.90), percentileMs(sorted, 0.95),
                percentileMs(sorted, 0.99), maxMs,
                new TreeMap<>(partDist), series
        );
    }

    @Override
    public SqlQueryResult runSqlQuery(SqlQueryRequest req) {
        String sql = req.sql() == null ? "" : req.sql().trim();
        long t0 = System.nanoTime();
        try {
            ClientResponse resp = client.callProcedure("@AdHoc", sql);
            long elapsedMicros = (System.nanoTime() - t0) / 1000L;
            if (resp.getStatus() != ClientResponse.SUCCESS) {
                return new SqlQueryResult(false, "VOLTDB_LIVE", List.of(), List.of(), elapsedMicros, resp.getStatusString());
            }
            if (resp.getResults().length == 0) {
                return new SqlQueryResult(true, "VOLTDB_LIVE", List.of("status"), List.of(List.of("OK")), elapsedMicros, null);
            }
            VoltTable t = resp.getResults()[0];
            List<String> cols = new ArrayList<>();
            for (int c = 0; c < t.getColumnCount(); c++) {
                cols.add(t.getColumnName(c));
            }
            List<List<Object>> rows = new ArrayList<>();
            while (t.advanceRow() && rows.size() < 100) {
                List<Object> row = new ArrayList<>(cols.size());
                for (int c = 0; c < cols.size(); c++) {
                    Object val = t.get(c, t.getColumnType(c));
                    if (val instanceof TimestampType ts) {
                        row.add(ts.toString());
                    } else if (val == null || t.wasNull()) {
                        row.add(null);
                    } else {
                        row.add(val);
                    }
                }
                rows.add(row);
            }
            return new SqlQueryResult(true, "VOLTDB_LIVE", cols, rows, elapsedMicros, null);
        } catch (Exception e) {
            return new SqlQueryResult(false, "VOLTDB_LIVE", List.of(), List.of(), 0, e.getMessage());
        }
    }

    private List<VelocityRowView> readTtlSamples() {
        List<VelocityRowView> rows = new ArrayList<>();
        try {
            ClientResponse resp = client.callProcedure("@AdHoc",
                    "SELECT event_id, account_id, amount_cents, country_code, event_ts FROM velocity_events ORDER BY event_ts DESC LIMIT 30;");
            if (resp.getStatus() == ClientResponse.SUCCESS && resp.getResults().length > 0) {
                VoltTable t = resp.getResults()[0];
                long now = System.currentTimeMillis();
                while (t.advanceRow()) {
                    long acctId = t.getLong("account_id");
                    long tsMs = toMillis(t.getTimestampAsTimestamp("event_ts"));
                    long exp = Math.max(0, config.ttlSeconds() - ((now - tsMs) / 1000L));
                    rows.add(new VelocityRowView(
                            t.getString("event_id"), acctId, t.getLong("amount_cents"),
                            t.getString("country_code"), tsMs, exp,
                            SeedData.partitionFor(acctId, config.partitionCount())
                    ));
                }
            }
        } catch (Exception ignored) {}
        return rows;
    }

    private List<ExportEventView> readExportCsvFiles() {
        List<ExportEventView> list = new ArrayList<>();
        if (!Files.isDirectory(exportDir)) return list;
        try (Stream<Path> files = Files.list(exportDir)) {
            List<Path> csvFiles = files
                    .filter(p -> p.getFileName().toString().endsWith(".csv"))
                    .sorted(Comparator.comparing(Path::getFileName).reversed())
                    .limit(5)
                    .toList();
            for (Path p : csvFiles) {
                List<String> lines = Files.readAllLines(p);
                for (int i = lines.size() - 1; i >= 0 && list.size() < 40; i--) {
                    String line = lines.get(i).trim();
                    if (line.isEmpty()) continue;
                    list.add(new ExportEventView("csv-" + list.size(), 0, "", "EXPORTED", 0, 0,
                            "", p.getFileName().toString(), "", System.currentTimeMillis(), line));
                }
            }
        } catch (Exception ignored) {}
        return list;
    }

    private AccountView readAccount(VoltTable t) {
        long id = t.getLong("account_id");
        return new AccountView(
                id,
                t.getString("holder_name"),
                t.getString("email"),
                t.getString("tier"),
                t.getString("home_country"),
                t.getLong("balance_cents"),
                t.getLong("daily_limit_cents"),
                t.getString("status"),
                SeedData.partitionFor(id, config.partitionCount())
        );
    }

    private static long toMillis(TimestampType ts) {
        return ts == null ? System.currentTimeMillis() : ts.getTime() / 1000L;
    }

    private static double percentileMs(List<Long> sortedNs, double p) {
        if (sortedNs.isEmpty()) return 0;
        int idx = (int) Math.min(sortedNs.size() - 1, Math.floor(p * sortedNs.size()));
        return sortedNs.get(idx) / 1_000_000.0;
    }

    @Override
    public void close() {
        try {
            client.close();
        } catch (InterruptedException ignored) {
            Thread.currentThread().interrupt();
        }
    }
}
