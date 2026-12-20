package com.voltpay.service;

import com.voltpay.config.AppConfig;
import com.voltpay.model.Models.*;
import com.voltpay.util.SeedData;

import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

/**
 * High-fidelity in-memory VoltDB architecture simulator for instant exploration
 * when a VoltDB Docker cluster isn't running yet.
 *
 * Mirrors real VoltDB behavior:
 *  - N single-threaded partition executors (zero locks inside single-partition calls)
 *  - Replicated tables (merchant_categories, fraud_rules)
 *  - Ordered multi-partition ACID execution for TransferFunds
 *  - Background TTL eviction scheduler removing expired velocity_events rows
 *  - Inline materialized view aggregations (mv_account_summary, mv_category_stats, mv_alert_summary)
 *  - Export stream ring buffer producing CSV lines matching deployment.xml
 */
public class DemoPaymentEngine implements PaymentEngine {

    private final AppConfig config;
    private final int partitions;
    private final int ttlSeconds;
    private final long startedAtMs = System.currentTimeMillis();
    private final ExecutorService[] partitionExecutors;
    private final ScheduledExecutorService ttlSweeper;

    private final ConcurrentHashMap<Long, MutableAccount> accounts = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, CategoryView> categories = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, FraudRuleView> rules = new ConcurrentHashMap<>();

    // Partitioned tables
    private final ConcurrentLinkedDeque<TransactionView> transactions = new ConcurrentLinkedDeque<>();
    private final ConcurrentLinkedDeque<FraudAlertView> alerts = new ConcurrentLinkedDeque<>();
    private final ConcurrentLinkedDeque<ExportEventView> exports = new ConcurrentLinkedDeque<>();
    private final ConcurrentHashMap<Long, ConcurrentLinkedDeque<VelocityItem>> velocityByAccount = new ConcurrentHashMap<>();

    // Real-time materialized views
    private final ConcurrentHashMap<String, AggBucket> mvAccountSummary = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, AggBucket> mvCategoryStats = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, AggBucket> mvAlertSummary = new ConcurrentHashMap<>();

    // Counters
    private final AtomicLong seq = new AtomicLong(1);
    private final AtomicLong totalLatencyMicros = new AtomicLong(0);
    private final AtomicLong totalTxCount = new AtomicLong(0);
    private final AtomicLong approvedCount = new AtomicLong(0);
    private final AtomicLong flaggedCount = new AtomicLong(0);
    private final AtomicLong blockedCount = new AtomicLong(0);
    private final AtomicLong declinedCount = new AtomicLong(0);
    private final AtomicLong totalVolumeCents = new AtomicLong(0);
    private final AtomicLong exportedCount = new AtomicLong(0);

    private static final int MAX_RECENT_TX = 250;
    private static final int MAX_RECENT_ALERTS = 150;
    private static final int MAX_RECENT_EXPORTS = 150;

    private static final class MutableAccount {
        final long accountId;
        final String holderName;
        final String email;
        final String tier;
        final String homeCountry;
        final long dailyLimitCents;
        final int partitionId;
        volatile long balanceCents;
        volatile String status;

        MutableAccount(AccountView v) {
            this.accountId = v.accountId();
            this.holderName = v.holderName();
            this.email = v.email();
            this.tier = v.tier();
            this.homeCountry = v.homeCountry();
            this.dailyLimitCents = v.dailyLimitCents();
            this.partitionId = v.partitionId();
            this.balanceCents = v.balanceCents();
            this.status = v.status();
        }

        AccountView toView() {
            return new AccountView(accountId, holderName, email, tier, homeCountry,
                    balanceCents, dailyLimitCents, status, partitionId);
        }
    }

    private record VelocityItem(String eventId, long accountId, long amountCents, String countryCode, long eventTsMs) {}

    private static final class AggBucket {
        final AtomicLong count = new AtomicLong();
        final AtomicLong sum = new AtomicLong();
    }

    public DemoPaymentEngine(AppConfig config) {
        this.config = config;
        this.partitions = Math.max(1, config.partitionCount());
        this.ttlSeconds = Math.max(15, config.ttlSeconds());

        this.partitionExecutors = new ExecutorService[partitions];
        for (int i = 0; i < partitions; i++) {
            final int pid = i;
            partitionExecutors[i] = Executors.newSingleThreadExecutor(r -> {
                Thread t = new Thread(r, "volt-sim-partition-" + pid);
                t.setDaemon(true);
                return t;
            });
        }

        for (CategoryView c : SeedData.categories()) {
            categories.put(c.categoryCode(), c);
        }
        for (FraudRuleView r : SeedData.rules()) {
            rules.put(r.ruleId(), r);
        }
        for (AccountView a : SeedData.accounts(partitions)) {
            accounts.put(a.accountId(), new MutableAccount(a));
            velocityByAccount.put(a.accountId(), new ConcurrentLinkedDeque<>());
        }

        // Background TTL eviction thread (mirrors VoltDB USING TTL sweeper)
        this.ttlSweeper = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "volt-sim-ttl-sweeper");
            t.setDaemon(true);
            return t;
        });
        this.ttlSweeper.scheduleAtFixedRate(this::evictExpiredVelocityRows, 1, 1, TimeUnit.SECONDS);

        // Pre-seed a few realistic starter transactions so the dashboard feels alive immediately
        seedStarterActivity();
    }

    private void seedStarterActivity() {
        processPayment(new PaymentRequest(1001, "CloudScale SaaS", "SAAS", "US", 49900));
        processPayment(new PaymentRequest(1002, "FreshMart Grocery", "GROCERY", "US", 12450));
        processPayment(new PaymentRequest(1003, "Bean & Brew Cafe", "DINING", "GB", 1850));
        processPayment(new PaymentRequest(1005, "CoinSwift Exchange", "CRYPTO", "SG", 285000));
        processPayment(new PaymentRequest(1004, "Orbit Airlines", "TRAVEL", "ES", 74000));
    }

    private void evictExpiredVelocityRows() {
        long cutoff = System.currentTimeMillis() - (ttlSeconds * 1000L);
        for (ConcurrentLinkedDeque<VelocityItem> deque : velocityByAccount.values()) {
            while (true) {
                VelocityItem head = deque.peekFirst();
                if (head == null || head.eventTsMs() >= cutoff) break;
                deque.pollFirst();
            }
        }
    }

    @Override
    public EngineStatus getStatus() {
        return new EngineStatus(
                "DEMO_SIMULATOR",
                true,
                config.voltHost(),
                config.voltPort(),
                partitions,
                ttlSeconds,
                "Running in-memory VoltDB simulator (4 single-threaded partition sites, live TTL sweeper & materialized views). Start Docker to connect to real VoltDB.",
                (System.currentTimeMillis() - startedAtMs) / 1000L,
                "Simulator",
                "In-Memory"
        );
    }

    @Override
    public ClusterStatusPayload getClusterStatus() {
        List<ClusterNodeView> nodes = List.of(
                new ClusterNodeView(0, "sim-node-1", "127.0.0.1", 21212, "Simulator", "In-Memory", partitions, "UP")
        );
        return new ClusterStatusPayload(
                "DEMO_SIMULATOR", "Simulator", "In-Memory", 1, 0, partitions, partitions,
                "Simulated single-node cluster (" + partitions + " single-threaded partitions). Start docker-compose.ha.yml for a 3-node kfactor=1 HA cluster.",
                nodes
        );
    }

    @Override
    public PaymentResult processPayment(PaymentRequest req) {
        if (req.amountCents() <= 0) {
            throw new IllegalArgumentException("Payment amount must be positive.");
        }
        int pid = SeedData.partitionFor(req.accountId(), partitions);
        Future<PaymentResult> future = partitionExecutors[pid].submit(() -> executeSinglePartitionPayment(req, pid));
        try {
            return future.get(5, TimeUnit.SECONDS);
        } catch (Exception e) {
            Throwable cause = e.getCause() != null ? e.getCause() : e;
            throw new RuntimeException(cause.getMessage(), cause);
        }
    }

    private PaymentResult executeSinglePartitionPayment(PaymentRequest req, int pid) {
        long startNs = System.nanoTime();
        long nowMs = System.currentTimeMillis();
        long windowCutoff = nowMs - 60_000L;

        MutableAccount acc = accounts.get(req.accountId());
        if (acc == null) {
            throw new IllegalArgumentException("Account not found: " + req.accountId());
        }

        String categoryCode = req.categoryCode() == null ? "RETAIL" : req.categoryCode().toUpperCase(Locale.ROOT);
        String countryCode = req.countryCode() == null ? acc.homeCountry : req.countryCode().toUpperCase(Locale.ROOT);
        String merchant = (req.merchantName() == null || req.merchantName().isBlank()) ? "Merchant" : req.merchantName().trim();

        CategoryView cat = categories.getOrDefault(categoryCode, new CategoryView(categoryCode, categoryCode, false, 10));
        int riskScore = cat.riskScoreBase();

        ConcurrentLinkedDeque<VelocityItem> velDeque = velocityByAccount.computeIfAbsent(acc.accountId, k -> new ConcurrentLinkedDeque<>());
        long recentCount = 0;
        long recentSum = 0;
        for (VelocityItem v : velDeque) {
            if (v.eventTsMs() >= windowCutoff) {
                recentCount++;
                recentSum += v.amountCents();
            }
        }

        FraudRuleView rHighAmt = rules.get("HIGH_AMOUNT");
        FraudRuleView rVelCnt = rules.get("VELOCITY_COUNT");
        FraudRuleView rVelSum = rules.get("VELOCITY_SUM");
        FraudRuleView rMcc = rules.get("HIGH_RISK_MCC");
        FraudRuleView rGeo = rules.get("GEO_MISMATCH");
        FraudRuleView rCrit = rules.get("CRITICAL_SCORE");

        List<String> triggered = new ArrayList<>();
        String primaryRule = "";
        String primaryReason = "";
        boolean shouldBlock = false;
        boolean shouldFlag = false;

        String txId = "TX-" + (100000 + seq.getAndIncrement());

        if (!"ACTIVE".equals(acc.status)) {
            long latMicros = Math.max(15, (System.nanoTime() - startNs) / 1000L);
            return recordAndReturn(txId, acc, merchant, categoryCode, countryCode, req.amountCents(),
                    "DECLINED", 100, "ACCOUNT_FROZEN", "ACCOUNT_FROZEN", "Account is frozen",
                    acc.balanceCents, recentCount, recentSum, false, pid, latMicros, nowMs, false);
        }

        if (rVelCnt != null && rVelCnt.enabled() && (recentCount + 1) > rVelCnt.thresholdValue()) {
            triggered.add("VELOCITY_COUNT");
            primaryRule = "VELOCITY_COUNT";
            primaryReason = "Exceeded " + rVelCnt.thresholdValue() + " txns in 60s TTL window (" + (recentCount + 1) + ")";
            riskScore += 45;
            shouldBlock = true;
        }
        if (rVelSum != null && rVelSum.enabled() && (recentSum + req.amountCents()) > rVelSum.thresholdValue()) {
            triggered.add("VELOCITY_SUM");
            if (primaryRule.isEmpty()) {
                primaryRule = "VELOCITY_SUM";
                primaryReason = String.format("60s cumulative spend exceeded $%.2f", rVelSum.thresholdValue() / 100.0);
            }
            riskScore += 25;
            shouldFlag = true;
        }
        if (rHighAmt != null && rHighAmt.enabled() && req.amountCents() >= rHighAmt.thresholdValue()) {
            triggered.add("HIGH_AMOUNT");
            if (primaryRule.isEmpty()) {
                primaryRule = "HIGH_AMOUNT";
                primaryReason = "Single payment exceeds high-value threshold";
            }
            riskScore += 28;
            shouldFlag = true;
        }
        if (rMcc != null && rMcc.enabled() && cat.highRisk()) {
            triggered.add("HIGH_RISK_MCC");
            if (primaryRule.isEmpty()) {
                primaryRule = "HIGH_RISK_MCC";
                primaryReason = "High-risk merchant category: " + categoryCode;
            }
            riskScore += 18;
            shouldFlag = true;
        }
        if (rGeo != null && rGeo.enabled() && !acc.homeCountry.equalsIgnoreCase(countryCode)) {
            triggered.add("GEO_MISMATCH");
            if (primaryRule.isEmpty()) {
                primaryRule = "GEO_MISMATCH";
                primaryReason = "Cross-border mismatch: home=" + acc.homeCountry + ", tx=" + countryCode;
            }
            riskScore += 22;
            shouldFlag = true;
        }

        riskScore = Math.min(100, riskScore);
        if (rCrit != null && rCrit.enabled() && riskScore >= rCrit.thresholdValue()) {
            triggered.add("CRITICAL_SCORE");
            if (primaryRule.isEmpty()) {
                primaryRule = "CRITICAL_SCORE";
                primaryReason = "Composite risk score reached " + riskScore;
            }
            shouldBlock = true;
        }

        String decision;
        long newBalance = acc.balanceCents;
        boolean createAlert = false;
        boolean doExport = false;

        if (shouldBlock) {
            decision = "BLOCKED";
            createAlert = true;
            doExport = true;
        } else if (acc.balanceCents < req.amountCents()) {
            decision = "DECLINED";
            triggered.add("INSUFFICIENT_FUNDS");
            primaryRule = "INSUFFICIENT_FUNDS";
            primaryReason = "Balance insufficient for payment";
        } else {
            newBalance = acc.balanceCents - req.amountCents();
            acc.balanceCents = newBalance;
            velDeque.addLast(new VelocityItem(txId + "-v", acc.accountId, req.amountCents(), countryCode, nowMs));
            recentCount++;
            recentSum += req.amountCents();
            if (shouldFlag) {
                decision = "FLAGGED";
                createAlert = true;
                doExport = true;
            } else {
                decision = "APPROVED";
            }
        }

        String rulesStr = String.join(",", triggered);
        long latMicros = Math.max(45, (System.nanoTime() - startNs) / 1000L);
        return recordAndReturn(txId, acc, merchant, categoryCode, countryCode, req.amountCents(),
                decision, riskScore, rulesStr, primaryRule, primaryReason,
                newBalance, recentCount, recentSum, doExport, pid, latMicros, nowMs, createAlert);
    }

    private PaymentResult recordAndReturn(
            String txId, MutableAccount acc, String merchant, String categoryCode, String countryCode,
            long amountCents, String decision, int riskScore, String rulesStr,
            String primaryRule, String primaryReason, long newBalance, long windowCount,
            long windowSum, boolean doExport, int pid, long latMicros, long nowMs, boolean createAlert) {

        TransactionView tx = new TransactionView(
                txId, acc.accountId, null, merchant, categoryCode, countryCode,
                amountCents, "PAYMENT", decision, riskScore, rulesStr, latMicros, nowMs, pid
        );
        pushTx(tx);

        // Update materialized views inline
        bumpAgg(mvAccountSummary, acc.accountId + "|" + decision, amountCents);
        bumpAgg(mvCategoryStats, categoryCode + "|" + decision, amountCents);

        totalTxCount.incrementAndGet();
        totalLatencyMicros.addAndGet(latMicros);
        totalVolumeCents.addAndGet(amountCents);
        switch (decision) {
            case "APPROVED" -> approvedCount.incrementAndGet();
            case "FLAGGED"  -> flaggedCount.incrementAndGet();
            case "BLOCKED"  -> blockedCount.incrementAndGet();
            default         -> declinedCount.incrementAndGet();
        }

        if (createAlert) {
            String severity = "BLOCKED".equals(decision) ? "CRITICAL" : (riskScore >= 60 ? "HIGH" : "MEDIUM");
            FraudAlertView alert = new FraudAlertView(
                    txId + "-a", acc.accountId, txId, severity, primaryRule, primaryReason, amountCents, "OPEN", nowMs
            );
            alerts.addFirst(alert);
            trimDeque(alerts, MAX_RECENT_ALERTS);
            bumpAgg(mvAlertSummary, severity + "|" + primaryRule, amountCents);
        }

        if (doExport) {
            String csv = String.format("%s,%d,%s,%s,%d,%d,%s,\"%s\",\"%s\",%s",
                    txId + "-e", acc.accountId, txId, decision, riskScore, amountCents,
                    countryCode, merchant.replace("\"", "'"), rulesStr, Instant.ofEpochMilli(nowMs));
            exports.addFirst(new ExportEventView(
                    txId + "-e", acc.accountId, txId, decision, riskScore, amountCents,
                    countryCode, merchant, rulesStr, nowMs, csv
            ));
            trimDeque(exports, MAX_RECENT_EXPORTS);
            exportedCount.incrementAndGet();
        }

        return new PaymentResult(
                txId, acc.accountId, decision, riskScore, rulesStr, newBalance,
                windowCount, windowSum, primaryReason, doExport, pid, latMicros, "SINGLE_PARTITION_ACID"
        );
    }

    @Override
    public synchronized TransferResult transferFunds(TransferRequest req) {
        if (req.fromAccountId() == req.toAccountId()) {
            throw new IllegalArgumentException("Source and destination accounts must differ.");
        }
        if (req.amountCents() <= 0) {
            throw new IllegalArgumentException("Transfer amount must be positive.");
        }
        long startNs = System.nanoTime();
        MutableAccount from = accounts.get(req.fromAccountId());
        MutableAccount to = accounts.get(req.toAccountId());
        if (from == null) throw new IllegalArgumentException("Source account not found: " + req.fromAccountId());
        if (to == null) throw new IllegalArgumentException("Destination account not found: " + req.toAccountId());
        if (from.balanceCents < req.amountCents()) {
            throw new IllegalArgumentException("Insufficient balance on account " + req.fromAccountId());
        }

        long nowMs = System.currentTimeMillis();
        String txId = "TR-" + (100000 + seq.getAndIncrement());

        from.balanceCents -= req.amountCents();
        to.balanceCents += req.amountCents();

        long latMicros = Math.max(120, (System.nanoTime() - startNs) / 1000L);
        pushTx(new TransactionView(txId + "-out", from.accountId, to.accountId, "Transfer to " + to.holderName,
                "SAAS", from.homeCountry, req.amountCents(), "TRANSFER_OUT", "APPROVED", 0, "", latMicros, nowMs, from.partitionId));
        pushTx(new TransactionView(txId + "-in", to.accountId, from.accountId, "Transfer from " + from.holderName,
                "SAAS", to.homeCountry, req.amountCents(), "TRANSFER_IN", "APPROVED", 0, "", latMicros, nowMs, to.partitionId));

        bumpAgg(mvAccountSummary, from.accountId + "|APPROVED", req.amountCents());
        bumpAgg(mvAccountSummary, to.accountId + "|APPROVED", req.amountCents());
        bumpAgg(mvCategoryStats, "SAAS|APPROVED", req.amountCents() * 2);
        totalTxCount.addAndGet(2);
        approvedCount.addAndGet(2);
        totalVolumeCents.addAndGet(req.amountCents() * 2);
        totalLatencyMicros.addAndGet(latMicros * 2);

        boolean cross = from.partitionId != to.partitionId;
        return new TransferResult(
                txId, from.accountId, to.accountId, from.balanceCents, to.balanceCents,
                req.amountCents(), from.partitionId, to.partitionId, cross, latMicros,
                cross ? "MULTI_PARTITION_ACID" : "SINGLE_PARTITION_ACID"
        );
    }

    @Override
    public FraudRuleView updateRule(String ruleId, RuleUpdateRequest req) {
        FraudRuleView existing = rules.get(ruleId);
        if (existing == null) {
            throw new IllegalArgumentException("Rule not found: " + ruleId);
        }
        FraudRuleView updated = new FraudRuleView(
                existing.ruleId(), existing.ruleName(), existing.description(),
                req.thresholdValue(), existing.action(), req.enabled()
        );
        rules.put(ruleId, updated);
        return updated;
    }

    @Override
    public AccountView resetBalance(TopUpRequest req) {
        if (req.balanceCents() < 0) throw new IllegalArgumentException("Balance cannot be negative.");
        MutableAccount acc = accounts.get(req.accountId());
        if (acc == null) throw new IllegalArgumentException("Account not found: " + req.accountId());
        acc.balanceCents = req.balanceCents();
        acc.status = "ACTIVE";
        return acc.toView();
    }

    @Override
    public AccountSnapshot getAccountSnapshot(long accountId) {
        MutableAccount acc = accounts.get(accountId);
        if (acc == null) throw new IllegalArgumentException("Account not found: " + accountId);

        Map<String, Long> decCounts = new LinkedHashMap<>();
        Map<String, Long> decVolumes = new LinkedHashMap<>();
        String prefix = accountId + "|";
        for (Map.Entry<String, AggBucket> e : mvAccountSummary.entrySet()) {
            if (e.getKey().startsWith(prefix)) {
                String dec = e.getKey().substring(prefix.length());
                decCounts.put(dec, e.getValue().count.get());
                decVolumes.put(dec, e.getValue().sum.get());
            }
        }

        long windowCutoff = System.currentTimeMillis() - 60_000L;
        long wCnt = 0;
        long wSum = 0;
        for (VelocityItem v : velocityByAccount.getOrDefault(accountId, new ConcurrentLinkedDeque<>())) {
            if (v.eventTsMs() >= windowCutoff) {
                wCnt++;
                wSum += v.amountCents();
            }
        }

        List<TransactionView> recent = transactions.stream()
                .filter(t -> t.accountId() == accountId)
                .limit(20)
                .toList();

        return new AccountSnapshot(acc.toView(), decCounts, decVolumes, wCnt, wSum, recent);
    }

    @Override
    public OverviewPayload getOverview() {
        evictExpiredVelocityRows();
        long nowMs = System.currentTimeMillis();

        List<AccountView> acctViews = accounts.values().stream()
                .sorted(Comparator.comparingLong(a -> a.accountId))
                .map(MutableAccount::toView)
                .toList();

        List<CategoryStatView> catStats = mvCategoryStats.entrySet().stream()
                .map(e -> {
                    String[] p = e.getKey().split("\\|", 2);
                    return new CategoryStatView(p[0], p[1], e.getValue().count.get(), e.getValue().sum.get());
                })
                .sorted(Comparator.comparingLong(CategoryStatView::totalAmountCents).reversed())
                .toList();

        List<AlertStatView> alertStats = mvAlertSummary.entrySet().stream()
                .map(e -> {
                    String[] p = e.getKey().split("\\|", 2);
                    return new AlertStatView(p[0], p[1], e.getValue().count.get(), e.getValue().sum.get());
                })
                .sorted(Comparator.comparingLong(AlertStatView::alertCount).reversed())
                .toList();

        long[] pTx = new long[partitions];
        long[] pApp = new long[partitions];
        long[] pFlag = new long[partitions];
        long[] pBlk = new long[partitions];
        long[] pAcct = new long[partitions];
        long[] pTtl = new long[partitions];

        for (AccountView a : acctViews) {
            pAcct[a.partitionId()]++;
            String prefix = a.accountId() + "|";
            for (Map.Entry<String, AggBucket> e : mvAccountSummary.entrySet()) {
                if (!e.getKey().startsWith(prefix)) continue;
                String dec = e.getKey().substring(prefix.length());
                long cnt = e.getValue().count.get();
                pTx[a.partitionId()] += cnt;
                if ("APPROVED".equals(dec)) pApp[a.partitionId()] += cnt;
                else if ("FLAGGED".equals(dec)) pFlag[a.partitionId()] += cnt;
                else if ("BLOCKED".equals(dec)) pBlk[a.partitionId()] += cnt;
            }
        }

        List<VelocityRowView> ttlSamples = new ArrayList<>();
        long activeTtlRows = 0;
        for (ConcurrentLinkedDeque<VelocityItem> deque : velocityByAccount.values()) {
            for (VelocityItem v : deque) {
                int pid = SeedData.partitionFor(v.accountId(), partitions);
                pTtl[pid]++;
                activeTtlRows++;
                if (ttlSamples.size() < 40) {
                    long expSec = Math.max(0, ttlSeconds - ((nowMs - v.eventTsMs()) / 1000L));
                    ttlSamples.add(new VelocityRowView(v.eventId(), v.accountId(), v.amountCents(),
                            v.countryCode(), v.eventTsMs(), expSec, pid));
                }
            }
        }
        ttlSamples.sort(Comparator.comparingLong(VelocityRowView::eventTsMs).reversed());

        List<PartitionStatView> partStats = new ArrayList<>();
        for (int i = 0; i < partitions; i++) {
            partStats.add(new PartitionStatView(i, pTx[i], pApp[i], pFlag[i], pBlk[i], pAcct[i], pTtl[i]));
        }

        long tCount = totalTxCount.get();
        double avgLat = tCount == 0 ? 0.0 : (double) totalLatencyMicros.get() / tCount;

        return new OverviewPayload(
                getStatus(),
                tCount,
                approvedCount.get(),
                flaggedCount.get(),
                blockedCount.get(),
                declinedCount.get(),
                totalVolumeCents.get(),
                activeTtlRows,
                exportedCount.get(),
                avgLat,
                acctViews,
                categories.values().stream().sorted(Comparator.comparing(CategoryView::categoryCode)).toList(),
                rules.values().stream().sorted(Comparator.comparing(FraudRuleView::ruleId)).toList(),
                catStats,
                alertStats,
                partStats,
                transactions.stream().limit(60).toList(),
                alerts.stream().limit(40).toList(),
                exports.stream().limit(40).toList(),
                ttlSamples
        );
    }

    @Override
    public BenchmarkResult runBenchmark(BenchmarkRequest req) {
        int count = Math.min(Math.max(req.count(), 10), 10_000);
        int concurrency = Math.min(Math.max(req.concurrency(), 1), 64);
        int fraudPct = req.effectiveFraudPercent();
        int transferPct = req.effectiveTransferPercent();
        int targetTps = req.effectiveTargetTps();

        List<Long> acctIds = new ArrayList<>(accounts.keySet());
        for (MutableAccount a : accounts.values()) {
            if (a.balanceCents < 1_000_000_000L) a.balanceCents = 1_000_000_000L;
        }

        final int buckets = 10;
        long[] bCount = new long[buckets];
        long[] bLatNs = new long[buckets];
        Object bucketLock = new Object();

        ExecutorService pool = Executors.newFixedThreadPool(concurrency);
        List<Long> latenciesNs = Collections.synchronizedList(new ArrayList<>(count));
        Map<Integer, Long> partDist = new ConcurrentHashMap<>();
        AtomicInteger succeeded = new AtomicInteger();
        AtomicInteger failed = new AtomicInteger();
        AtomicInteger approved = new AtomicInteger();
        AtomicInteger flagged = new AtomicInteger();
        AtomicInteger blocked = new AtomicInteger();
        AtomicInteger declined = new AtomicInteger();
        AtomicInteger transfers = new AtomicInteger();

        long startAll = System.nanoTime();
        CountDownLatch latch = new CountDownLatch(count);
        for (int i = 0; i < count; i++) {
            final int idx = i;
            if (targetTps > 0 && idx > 0) {
                long expectedNs = (long) (idx * (1_000_000_000.0 / targetTps));
                long diffNs = expectedNs - (System.nanoTime() - startAll);
                if (diffNs > 1_000_000L) {
                    try { Thread.sleep(diffNs / 1_000_000L); } catch (InterruptedException ignored) { Thread.currentThread().interrupt(); }
                }
            }
            pool.submit(() -> {
                try {
                    ThreadLocalRandom rng = ThreadLocalRandom.current();
                    int bucketIdx = Math.min(buckets - 1, (int) ((idx * (long) buckets) / count));
                    long t0 = System.nanoTime();

                    if (transferPct > 0 && rng.nextInt(100) < transferPct) {
                        long fromId = acctIds.get(idx % acctIds.size());
                        long toId = acctIds.get((idx + 1) % acctIds.size());
                        TransferResult tr = transferFunds(new TransferRequest(fromId, toId, 500L + rng.nextLong(5_000L)));
                        long lat = System.nanoTime() - t0;
                        latenciesNs.add(lat);
                        synchronized (bucketLock) { bCount[bucketIdx]++; bLatNs[bucketIdx] += lat; }
                        succeeded.incrementAndGet();
                        transfers.incrementAndGet();
                        approved.incrementAndGet();
                        partDist.merge(tr.fromPartition(), 1L, Long::sum);
                    } else {
                        long accountId = acctIds.get(idx % acctIds.size());
                        boolean risky = fraudPct > 0 && rng.nextInt(100) < fraudPct;
                        int mIdx = risky ? (4 + rng.nextInt(4)) : (idx % 4);
                        String merchant = SeedData.SAMPLE_MERCHANTS[mIdx];
                        String cat = SeedData.SAMPLE_CATEGORIES[mIdx];
                        String country = (risky && rng.nextBoolean())
                                ? SeedData.SAMPLE_COUNTRIES[rng.nextInt(SeedData.SAMPLE_COUNTRIES.length)]
                                : accounts.get(accountId).homeCountry;
                        long amount = risky
                                ? 260_000L + rng.nextLong(180_000L)
                                : 1_500L + rng.nextLong(35_000L);

                        PaymentResult res = processPayment(new PaymentRequest(accountId, merchant, cat, country, amount));
                        long lat = System.nanoTime() - t0;
                        latenciesNs.add(lat);
                        synchronized (bucketLock) { bCount[bucketIdx]++; bLatNs[bucketIdx] += lat; }
                        succeeded.incrementAndGet();
                        partDist.merge(res.partitionId(), 1L, Long::sum);
                        switch (res.decision()) {
                            case "APPROVED" -> approved.incrementAndGet();
                            case "FLAGGED"  -> flagged.incrementAndGet();
                            case "BLOCKED"  -> blocked.incrementAndGet();
                            default         -> declined.incrementAndGet();
                        }
                    }
                } catch (Exception e) {
                    failed.incrementAndGet();
                } finally {
                    latch.countDown();
                }
            });
        }

        try {
            latch.await(90, TimeUnit.SECONDS);
        } catch (InterruptedException ignored) {
            Thread.currentThread().interrupt();
        } finally {
            pool.shutdownNow();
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
                "RUN-" + System.currentTimeMillis() % 100000,
                System.currentTimeMillis(),
                "DEMO_SIMULATOR", count, concurrency, fraudPct, transferPct,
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
        long startNs = System.nanoTime();
        String raw = req.sql() == null ? "" : req.sql().trim();
        String norm = raw.toLowerCase(Locale.ROOT).replaceAll("\\s+", " ");
        try {
            if (!norm.startsWith("select")) {
                return new SqlQueryResult(false, "DEMO_SIMULATOR", List.of(), List.of(), 0,
                        "Demo SQL explorer supports read-only SELECT queries against accounts, transactions, fraud_alerts, fraud_rules, merchant_categories, velocity_events, mv_account_summary, mv_category_stats, mv_alert_summary.");
            }
            List<String> cols;
            List<List<Object>> rows = new ArrayList<>();
            if (norm.contains("from accounts")) {
                cols = List.of("account_id", "holder_name", "tier", "home_country", "balance_cents", "status", "partition_id");
                for (MutableAccount a : accounts.values().stream().sorted(Comparator.comparingLong(x -> x.accountId)).toList()) {
                    rows.add(List.of(a.accountId, a.holderName, a.tier, a.homeCountry, a.balanceCents, a.status, a.partitionId));
                }
            } else if (norm.contains("from mv_category_stats")) {
                cols = List.of("category_code", "decision", "tx_count", "total_amount_cents");
                for (Map.Entry<String, AggBucket> e : mvCategoryStats.entrySet()) {
                    String[] p = e.getKey().split("\\|", 2);
                    rows.add(List.of(p[0], p[1], e.getValue().count.get(), e.getValue().sum.get()));
                }
            } else if (norm.contains("from mv_account_summary")) {
                cols = List.of("account_id", "decision", "tx_count", "total_amount_cents");
                for (Map.Entry<String, AggBucket> e : mvAccountSummary.entrySet()) {
                    String[] p = e.getKey().split("\\|", 2);
                    rows.add(List.of(Long.parseLong(p[0]), p[1], e.getValue().count.get(), e.getValue().sum.get()));
                }
            } else if (norm.contains("from mv_alert_summary")) {
                cols = List.of("severity", "rule_id", "alert_count", "total_amount_cents");
                for (Map.Entry<String, AggBucket> e : mvAlertSummary.entrySet()) {
                    String[] p = e.getKey().split("\\|", 2);
                    rows.add(List.of(p[0], p[1], e.getValue().count.get(), e.getValue().sum.get()));
                }
            } else if (norm.contains("from fraud_rules")) {
                cols = List.of("rule_id", "rule_name", "threshold_value", "action", "is_enabled");
                for (FraudRuleView r : rules.values()) {
                    rows.add(List.of(r.ruleId(), r.ruleName(), r.thresholdValue(), r.action(), r.enabled() ? 1 : 0));
                }
            } else if (norm.contains("from merchant_categories")) {
                cols = List.of("category_code", "display_name", "is_high_risk", "risk_score_base");
                for (CategoryView c : categories.values()) {
                    rows.add(List.of(c.categoryCode(), c.displayName(), c.highRisk() ? 1 : 0, c.riskScoreBase()));
                }
            } else if (norm.contains("from fraud_alerts")) {
                cols = List.of("alert_id", "account_id", "severity", "rule_id", "reason", "amount_cents");
                for (FraudAlertView a : alerts.stream().limit(30).toList()) {
                    rows.add(List.of(a.alertId(), a.accountId(), a.severity(), a.ruleId(), a.reason(), a.amountCents()));
                }
            } else if (norm.contains("from velocity_events")) {
                evictExpiredVelocityRows();
                cols = List.of("event_id", "account_id", "amount_cents", "country_code", "expires_in_s");
                long now = System.currentTimeMillis();
                for (ConcurrentLinkedDeque<VelocityItem> d : velocityByAccount.values()) {
                    for (VelocityItem v : d) {
                        rows.add(List.of(v.eventId(), v.accountId(), v.amountCents(), v.countryCode(),
                                Math.max(0, ttlSeconds - ((now - v.eventTsMs()) / 1000L))));
                        if (rows.size() >= 40) break;
                    }
                    if (rows.size() >= 40) break;
                }
            } else if (norm.contains("from transactions")) {
                cols = List.of("tx_id", "account_id", "merchant_name", "category_code", "amount_cents", "decision", "risk_score");
                for (TransactionView t : transactions.stream().limit(40).toList()) {
                    rows.add(List.of(t.txId(), t.accountId(), t.merchantName(), t.categoryCode(),
                            t.amountCents(), t.decision(), t.riskScore()));
                }
            } else {
                return new SqlQueryResult(false, "DEMO_SIMULATOR", List.of(), List.of(), 0,
                        "Unknown table in demo mode. Connect to live VoltDB for full @AdHoc SQL execution.");
            }
            long elapsedMicros = Math.max(12, (System.nanoTime() - startNs) / 1000L);
            return new SqlQueryResult(true, "DEMO_SIMULATOR", cols, rows, elapsedMicros, null);
        } catch (Exception e) {
            return new SqlQueryResult(false, "DEMO_SIMULATOR", List.of(), List.of(), 0, e.getMessage());
        }
    }

    private void pushTx(TransactionView tx) {
        transactions.addFirst(tx);
        trimDeque(transactions, MAX_RECENT_TX);
    }

    private void bumpAgg(ConcurrentHashMap<String, AggBucket> map, String key, long amount) {
        AggBucket b = map.computeIfAbsent(key, k -> new AggBucket());
        b.count.incrementAndGet();
        b.sum.addAndGet(amount);
    }

    private static <T> void trimDeque(ConcurrentLinkedDeque<T> deque, int max) {
        while (deque.size() > max) {
            deque.pollLast();
        }
    }

    private static double percentileMs(List<Long> sortedNs, double p) {
        if (sortedNs.isEmpty()) return 0;
        int idx = (int) Math.min(sortedNs.size() - 1, Math.floor(p * sortedNs.size()));
        return sortedNs.get(idx) / 1_000_000.0;
    }

    @Override
    public void close() {
        ttlSweeper.shutdownNow();
        for (ExecutorService ex : partitionExecutors) {
            ex.shutdownNow();
        }
    }
}
