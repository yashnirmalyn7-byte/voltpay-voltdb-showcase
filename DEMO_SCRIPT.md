# VoltPay — Complete 8-Step Live Demo Script

A presenter-ready walkthrough showcasing **Volt Active Data (VoltDB) 15.2.0** through **VoltPay**, a real-time FinTech payments & fraud-detection engine.

Every step uses the **same 6 sections**:
1. **What to do**
2. **Feature highlighted**
3. **What differentiates VoltDB**
4. **Code artifact used**
5. **Key benefits (vs. traditional RDBMS / NoSQL)**
6. **Talking point you can say**

> **See also:** [ARCHITECTURE.md](ARCHITECTURE.md) (Solution Architecture, Process Flow & ERD) · [README.md](README.md) (Setup & Environment Variables)

---

## Pre-Demo Checklist (~2 Minutes)

```bash
# 1. Start VoltDB 15.2.0 Developer Edition (Docker Desktop running)
docker compose up -d
./voltdb/init-db.sh

# 2. (Optional) Start real Apache Kafka (KRaft mode)
docker compose -f docker-compose.kafka.yml up -d

# 3. Start the VoltPay dashboard (in a separate terminal tab)
./start.sh
```

- Open **`http://localhost:8090`** and verify the top-right badge reads **`VOLTDB LIVE · 15.2.0 Developer Edition`**.
- *(Optional)* If using real Kafka, open the **Kafka & Webhooks** tab and click **Connect Kafka** so the mode reads **`KAFKA_LIVE`**.

### 1-Minute End-to-End Pitch
> *"VoltPay replaces a fragile stack of cache + database + rules engine + analytics store with one strongly consistent, in-memory decisioning platform. For every payment, VoltDB checks balance, evaluates live fraud rules, checks a 60-second sliding window, updates inline materialized views, and emits suspicious events asynchronously to Kafka and signed webhooks — all before approving the swipe."*

---

## Step 1 of 8 — Set the Stage: Live Engine & Co-Located Partitions

### What to do
1. Open **`http://localhost:8090`** (with Docker VoltDB running and `./start.sh` active).
2. Point to the top-right badge: **`VOLTDB LIVE · 15.2.0 Developer Edition`**.
3. Stay on the **Overview & Partitions** tab and highlight the **Partition Distribution** cards (`PARTITION #0` – `#3`, each owning `2 accounts`).
4. Briefly point out the KPI strip (**Total Transactions**, **Avg Latency µs**, **Active TTL Window**, **Export Stream Rows**).

### Feature highlighted
- **Co-Located Horizontal Partitioning** (`PARTITION TABLE ... ON COLUMN account_id`) with single-threaded execution sites and live cluster identity.

### What differentiates VoltDB
- Traditional RDBMSs (Postgres/MySQL/Oracle) put all rows in shared tables protected by locks, latches, and buffer-pool contention. NoSQL databases shard data, but give up full SQL and multi-row ACID.
- **VoltDB shards by `account_id` across CPU-pinned, single-threaded partitions** and keeps related tables (`accounts`, `transactions`, `velocity_events`, `fraud_alerts`) co-located on the *same* partition — eliminating locks and cross-node hops on the hot path while keeping **100% SQL + ACID**.

### Code artifact used
- **Partitioned table DDL (`ON COLUMN account_id`):** `accounts` ([voltdb/schema.sql#L44-L56](voltdb/schema.sql#L44-L56)), `transactions` ([voltdb/schema.sql#L58-L74](voltdb/schema.sql#L58-L74)), `velocity_events` ([voltdb/schema.sql#L84-L93](voltdb/schema.sql#L84-L93)), `fraud_alerts` ([voltdb/schema.sql#L100-L112](voltdb/schema.sql#L100-L112))
- **Partition count & site config:** `sitesperhost="4"` in [voltdb/deployment.xml](voltdb/deployment.xml)
- **Live cluster version & badge probe:** `refreshServerInfo()` & `getStatus()` in [src/main/java/com/voltpay/service/VoltDbPaymentEngine.java](src/main/java/com/voltpay/service/VoltDbPaymentEngine.java)
- **Partition key routing helper:** `partitionFor(...)` in [src/main/java/com/voltpay/util/SeedData.java](src/main/java/com/voltpay/util/SeedData.java)

### Key benefits (vs. traditional RDBMS / NoSQL)
- **Compute time saved:** Eliminates lock acquisition, latch contention, and cross-node network joins on single-account requests — every CPU core stays dedicated to useful work.
- **Strong consistency with linear scale:** You get horizontal sharding *and* full SQL/ACID on the same partition without sacrificing correctness.
- **Fewer concurrency bugs:** Single-threaded execution per partition eliminates deadlocks, lost updates, and race conditions at the architectural level.
- **Predictable latency:** No garbage-collection-style lock queues or noisy-neighbor contention across unrelated accounts.

### Talking point you can say
> *"Every account and all of its transactions, velocity history, and fraud alerts live together on one single-threaded CPU core — no lock contention, no cache lag, and linear scale just by adding partitions."*

---

## Step 2 of 8 — Single-Partition ACID Payment & Real-Time Fraud Scoring

### What to do
1. Open the **Payments & ACID Lab** tab.
2. Click **Normal Coffee ($12)** → **Execute ProcessPayment**.
   - Show the result box: `APPROVED`, single-partition badge, low risk score, updated balance, and 60s window count.
3. Click **High-Value Crypto ($3,200)** → **Execute ProcessPayment**.
   - Point out that `HIGH_AMOUNT` + `HIGH_RISK_MCC` fired **inside the same transaction**, raising the risk score, creating a `fraud_alerts` row, and marking `Exported: YES`.
4. Switch briefly to **Overview & Partitions** (or glance at **Live Transaction Feed** & **Fraud Alerts**) to show the balance, alert, and materialized view updated instantaneously.

### Feature highlighted
- **Single-Partition Java Stored Procedure (`ProcessPayment`)** executing balance check, replicated-table rule/category joins, TTL velocity check, fraud scoring, ledger debit, alert insertion, and export stream emission as **one atomic ACID transaction**.

### What differentiates VoltDB
- In a typical stack (Postgres + Redis + Rules Engine + Kafka), fraud checks happen across multiple network round trips — creating race conditions (e.g., two payments passing a balance check simultaneously) or pushing fraud detection to post-settlement batch.
- **VoltDB moves the decisioning logic *to* the data.** Because `ProcessPayment` executes serially in memory on a single partition thread using deterministic cluster time (`getTransactionTime()`), it runs with **zero locks, zero two-phase commit, and zero race conditions** — *before* the payment is approved.

### Code artifact used
- **Single-partition Java stored procedure:** [voltdb/procedures/src/main/java/com/voltpay/procs/ProcessPayment.java](voltdb/procedures/src/main/java/com/voltpay/procs/ProcessPayment.java)
- **Deterministic cluster timestamp (HA-safe):** `this.getTransactionTime()` in [ProcessPayment.java#L83](voltdb/procedures/src/main/java/com/voltpay/procs/ProcessPayment.java#L83)
- **Procedure partitioning registration:** `PARTITION PROCEDURE ProcessPayment ON TABLE accounts COLUMN account_id` in [voltdb/schema.sql#L188-L189](voltdb/schema.sql#L188-L189)
- **Java client invocation:** `processPayment(...)` in [src/main/java/com/voltpay/service/VoltDbPaymentEngine.java](src/main/java/com/voltpay/service/VoltDbPaymentEngine.java)

### Key benefits (vs. traditional RDBMS / NoSQL)
- **Compute & network time saved:** Replaces 5–6 separate client-to-DB round trips with **one** stored procedure call — cutting latency dramatically.
- **Eliminates double-spend & race conditions:** Balance check, fraud evaluation, and debit happen atomically with zero gap for concurrent requests to slip through.
- **Consistent decisioning & replication:** Deterministic timestamps ensure primary and replica nodes (`kfactor=1`) always compute bit-for-bit identical outcomes.
- **Catches fraud *before* money leaves:** Stops bad transactions inline instead of discovering them hours later in a batch job.

### Talking point you can say
> *"Notice we didn’t approve the payment and check fraud later — VoltDB evaluated the rules, checked the 60-second history, updated the ledger, raised the alert, and triggered downstream export in a single atomic step."*

---

## Step 3 of 8 — Velocity Burst Attack & Automatic TTL Expiration

### What to do
1. Stay on **Payments & ACID Lab** and pick a fresh account (for example **`#1008 — Chloe Brooks`**).
2. Click **⚡ Burst 6× Velocity Attack**.
   - Show the result box: payments **#1–#5 are `APPROVED`** (building up `window=1` through `window=5`), and payment **#6 is immediately `BLOCKED`** by `VELOCITY_COUNT` without debiting the balance.
3. Click the **Fraud Rules & TTL** tab.
4. Point to the **TTL Sliding Window (`velocity_events`)** table on the right and watch the **`Expires In`** column tick down from `120s` toward `0s` as rows automatically disappear.

### Feature highlighted
- **Sliding-Window Velocity Check** backed by **`USING TTL 120 SECONDS ON COLUMN event_ts`** automatic background expiration.

### What differentiates VoltDB
- Keeping real-time rolling windows in a traditional RDBMS requires periodic `DELETE` cron jobs that bloat tables, trigger heavy vacuuming/compaction, and spike OLTP latency. Putting them in Redis means juggling two separate systems with no transactional consistency between the window counter and the account ledger.
- **VoltDB enforces TTL natively on an in-memory ACID table** (`velocity_events`), co-located with the account. Rows expire automatically in the background so **RAM stays strictly bounded** even at tens of thousands of TPS — with zero external cache or cleanup scripts.

### Code artifact used
- **TTL table DDL & indexes:** `CREATE TABLE velocity_events ... USING TTL 120 SECONDS ON COLUMN event_ts` in [voltdb/schema.sql#L84-L95](voltdb/schema.sql#L84-L95)
- **Sliding-window query & insert:** `getVelocityWindow` & `insertVelocity` in [voltdb/procedures/src/main/java/com/voltpay/procs/ProcessPayment.java](voltdb/procedures/src/main/java/com/voltpay/procs/ProcessPayment.java)
- **Demo TTL sweeper parity (offline mode):** `evictExpiredVelocityRows()` in [src/main/java/com/voltpay/service/DemoPaymentEngine.java](src/main/java/com/voltpay/service/DemoPaymentEngine.java)

### Key benefits (vs. traditional RDBMS / NoSQL)
- **Bounded memory & lower infrastructure cost:** RAM footprint depends only on the active time window, not total lifetime transaction history.
- **Zero cleanup compute spikes:** No bulk `DELETE` jobs, table vacuuming, or lock storms stealing CPU during peak hours.
- **Strict burst accuracy:** Unlike eventually consistent counters in distributed caches, the 6th rapid transaction is **guaranteed** to see the first 5 committed rows.
- **Simpler operations:** Replaces a separate Redis cluster and sync pipeline with one SQL clause (`USING TTL`).

### Talking point you can say
> *"Payments 1 through 5 hit the exact same partition serially, so payment #6 couldn't sneak past the limit even in a burst — and 120 seconds later, VoltDB automatically frees that memory with zero cron jobs."*

---

## Step 4 of 8 — Zero-Downtime Fraud Rule Hot-Toggle

### What to do
1. Stay on the **Fraud Rules & TTL** tab.
2. In the **Replicated Fraud Rules** panel on the left, find **`HIGH_AMOUNT` (`High-Value Payment`)** and toggle the switch **OFF** (or edit its threshold and click **Apply Live**).
3. Go back to **Payments & ACID Lab**, click **High-Value Crypto ($3,200)** → **Execute ProcessPayment**.
   - Point out that `HIGH_AMOUNT` no longer fires — with **zero restart, zero redeploy, and zero downtime**.
4. Toggle `HIGH_AMOUNT` back **ON** so the rest of the demo runs with full protection.

### Feature highlighted
- **Replicated Reference Tables** (`fraud_rules`, `merchant_categories`) with live atomic updates across every partition.

### What differentiates VoltDB
- In most distributed databases, joining a hot transactional table with a rules/config table forces expensive cross-node network shuffles — or forces developers to cache rules in application memory (which goes stale or needs pub/sub invalidation).
- **VoltDB replicates small reference tables in full onto every partition.** Single-partition procedures like `ProcessPayment` read rules **100% locally in memory with zero network hops**, while `ToggleFraudRule` updates every copy atomically so changes take effect immediately on the very next transaction.

### Code artifact used
- **Replicated table DDL (no `PARTITION TABLE`):** `merchant_categories` & `fraud_rules` in [voltdb/schema.sql#L19-L36](voltdb/schema.sql#L19-L36)
- **Live update stored procedure (multi-partition):** [voltdb/procedures/src/main/java/com/voltpay/procs/ToggleFraudRule.java](voltdb/procedures/src/main/java/com/voltpay/procs/ToggleFraudRule.java)
- **Local replicated read inside hot path:** `getCategory` & `getFraudRules` in [ProcessPayment.java#L27-L34](voltdb/procedures/src/main/java/com/voltpay/procs/ProcessPayment.java#L27-L34)

### Key benefits (vs. traditional RDBMS / NoSQL)
- **Zero-hop local reads (compute & latency saved):** Every partition reads fraud rules directly from local RAM — no distributed joins or external config-service calls.
- **Instant cluster-wide consistency:** Unlike app-memory caches or TTL-cached configs, there is **no stale window** where half the servers use the old rule and half use the new one.
- **Zero downtime & faster incident response:** Fraud ops can tighten or relax thresholds in milliseconds during a live attack without deploying code or restarting services.
- **Fewer integration errors:** Single source of truth in SQL — no out-of-sync config files or failed cache-invalidation broadcasts.

### Talking point you can say
> *"Operations just changed a fraud rule across the entire cluster in real time — no restart, no cache invalidation lag, and zero network overhead when payments read that rule."*

---

## Step 5 of 8 — Multi-Partition Atomic Transfer

### What to do
1. Open the **Payments & ACID Lab** tab and look at the **Transfer Funds** panel on the right.
2. Select **`#1001 — Aarav Mehta`** as **From Account** and **`#1002 — Maya Lin`** as **To Account** (notice the shard indicator reads **`CROSS-PARTITION ACID TRANSACTION`**).
3. Enter **`250.00`** and click **Execute Atomic Transfer**.
   - Show the result box: `COMMITTED`, `MULTI_PARTITION_ACID`, both partition IDs, and **both updated balances** returned together.
4. *(Optional comparison)* Pick two accounts on the **same** partition (the indicator flips to **`SAME PARTITION`**) to contrast local vs. cross-shard execution.

### Feature highlighted
- **Multi-Partition ACID Stored Procedure (`TransferFunds`)** providing strict **serializable isolation** across different partitions.

### What differentiates VoltDB
- Many sharded NoSQL and NewSQL systems either forbid cross-shard transactions, push conflict-resolution retries onto application code, or fall back to eventual consistency (risking double-spends or missing money during retries).
- **VoltDB supports both modes seamlessly in one database:** single-partition procedures (`ProcessPayment`) run at maximum lock-free speed, while multi-partition procedures (`TransferFunds`) coordinate automatically under **strong serializable ACID** — so debit and credit either **both commit or both roll back**, with zero phantom reads or partial transfers.

### Code artifact used
- **Multi-partition Java stored procedure:** [voltdb/procedures/src/main/java/com/voltpay/procs/TransferFunds.java](voltdb/procedures/src/main/java/com/voltpay/procs/TransferFunds.java)
- **Procedure registration (unpartitioned = multi-partition):** [voltdb/schema.sql#L198](voltdb/schema.sql#L198)
- **Java client invocation:** `transferFunds(...)` in [src/main/java/com/voltpay/service/VoltDbPaymentEngine.java](src/main/java/com/voltpay/service/VoltDbPaymentEngine.java)

### Key benefits (vs. traditional RDBMS / NoSQL)
- **Guaranteed financial consistency:** Debit and credit are strictly atomic across shards — money can never disappear or be duplicated mid-transfer.
- **Avoids error-prone saga/compensation code:** No need to build manual rollback queues, idempotency tables, or retry loops in microservices for cross-account transfers.
- **Optimal compute balance:** Fast single-partition workloads stay fast while complex multi-partition operations still get full serializability when needed.
- **Audit-clean ledger:** Both `TRANSFER_OUT` and `TRANSFER_IN` rows commit together in lockstep.

### Talking point you can say
> *"VoltDB lets us keep 90% of traffic on the ultra-fast single-partition path — and for the money movements that genuinely cross shards, we still get ironclad serializable ACID with zero retry spaghetti in app code."*

---

## Step 6 of 8 — Real-Time Materialized Views & `@AdHoc` SQL

### What to do
1. Open the **Exports & SQL** tab.
2. Click the **`mv_category_stats`** SQL chip — point out the exact live totals by category & decision and the execution time (`µs`) displayed beside the button.
3. Click **`mv_account_summary`** and **`mv_alert_summary`** to show instant account and alert breakdowns.
4. Click **`@SystemInformation`** to show live VoltDB cluster metadata queried via SQL right inside the same UI.

### Feature highlighted
- **Inline Real-Time Materialized Views** (`mv_account_summary`, `mv_category_stats`, `mv_alert_summary`) + **`@AdHoc` SQL** queries.

### What differentiates VoltDB
- In regular RDBMSs (Postgres/Oracle), `GROUP BY` dashboards either run expensive full-table scans on live OLTP tables (hurting transaction latency) or rely on periodic `REFRESH MATERIALIZED VIEW` / ETL jobs that serve **stale** numbers. Most NoSQL stores lack real-time SQL aggregations altogether and force you to stream data into Spark/ClickHouse/Elastic just to build a dashboard.
- **VoltDB updates materialized views synchronously inside the same `COMMIT` as the write.** Reads hit pre-aggregated rows directly in RAM in O(1) time with **zero ETL lag**.

### Code artifact used
- **Materialized View DDL:** `mv_account_summary` ([voltdb/schema.sql#L120-L132](voltdb/schema.sql#L120-L132)), `mv_category_stats` ([voltdb/schema.sql#L134-L146](voltdb/schema.sql#L134-L146)), `mv_alert_summary` ([voltdb/schema.sql#L148-L160](voltdb/schema.sql#L148-L160))
- **Analytics stored procedure reading MVs in one round trip:** [voltdb/procedures/src/main/java/com/voltpay/procs/GetGlobalAnalytics.java](voltdb/procedures/src/main/java/com/voltpay/procs/GetGlobalAnalytics.java)
- **Ad-hoc SQL execution (`@AdHoc`):** `runSqlQuery(...)` in [src/main/java/com/voltpay/service/VoltDbPaymentEngine.java](src/main/java/com/voltpay/service/VoltDbPaymentEngine.java)

### Key benefits (vs. traditional RDBMS / NoSQL)
- **Compute time saved:** Eliminates repeated `GROUP BY` / `SUM` full-table scans on hot transactional tables — queries read tiny pre-computed summary rows instead of millions of raw transactions.
- **Strict consistency (no stale dashboards):** Summary numbers match the underlying ledger **to the exact transaction** — never seconds or minutes behind like async ETL pipelines or read replicas.
- **Fewer errors & simpler stack:** No drift between OLTP truth and analytics cache, no missed refresh jobs, and no extra reporting pipeline to debug or reconcile.
- **Predictable OLTP latency:** Dashboard polling won't spike CPU or stall incoming payments.

### Talking point you can say
> *"Every single dashboard chart and fraud total here is exact to the last millisecond — VoltDB maintains the rollups inline as transactions commit, so we save compute and never have stale analytics."*

---

## Step 7 of 8 — Real-Time Export Stream → Kafka & Signed Webhooks

### What to do
1. Open the **Kafka & Webhooks** tab.
2. Point out the **Kafka Consumer Mode** card (`voltpay.fraud.events`), **Webhook Deliveries**, and **VoltDB CSV Export Tailer** KPIs.
   - *(If real Kafka is running via `docker compose -f docker-compose.kafka.yml up -d`, click **Connect Kafka** so the mode reads **`KAFKA_LIVE`**; otherwise it uses the built-in `LOCAL_QUEUE` mirror.)*
3. Click **Send Test Event** (or trigger a real risky payment from Step 2 — both flow automatically!).
4. Highlight three things on screen:
   - Event appears in the **Apache Kafka Consumer** table with partition & offset (`P# @ offset`).
   - **Outbound Delivery Log** shows **`HTTP 200`** with delivery latency in `ms`.
   - **Built-in Sink Inbox** displays **`HMAC VALID`** — proving cryptographic signature verification (`X-VoltPay-Signature`).
5. *(Bonus)* Mention you can paste any external URL (Slack, Discord, `webhook.site`, or a microservice) into **Webhook Target** and click **Save Target** to route alerts out live.

### Feature highlighted
- **Write-Only Export Streams (`CREATE STREAM ... EXPORT TO TARGET`)** decoupled from the hot transaction path, bridged into **Apache Kafka** and **HMAC-SHA256 signed webhooks**.

### What differentiates VoltDB
- In regular RDBMSs, calling an external API, webhook, or Kafka broker directly inside a DB transaction blocks locks and kills throughput — or requires building a fragile CDC/Debezium stack reading binary write-ahead logs after the fact.
- **VoltDB provides a native, ordered, fire-and-forget `STREAM` primitive** directly in SQL (`fraud_event_stream`). Rows flow straight out to the export connector (`file` CSV in dev/Developer Edition, or native **`kafka` / `jdbc`** connectors in Enterprise) with **zero RAM retention inside VoltDB** and **zero blocking** of the payment commit.

### Code artifact used
- **Export Stream DDL:** `CREATE STREAM fraud_event_stream` in [voltdb/schema.sql#L167-L180](voltdb/schema.sql#L167-L180)
- **Export target config (`fraud_export`):** [voltdb/deployment.xml#L19-L25](voltdb/deployment.xml#L19-L25)
- **Inline emit inside ACID procedure:** `exportFraudEvent` in [ProcessPayment.java#L63-L68](voltdb/procedures/src/main/java/com/voltpay/procs/ProcessPayment.java#L63-L68) and [ProcessPayment.java#L256](voltdb/procedures/src/main/java/com/voltpay/procs/ProcessPayment.java#L256)
- **Kafka Producer/Consumer, CSV tailer & HMAC Webhook dispatcher:** [src/main/java/com/voltpay/service/EventStreamBridge.java](src/main/java/com/voltpay/service/EventStreamBridge.java)
- **Optional real Kafka broker (KRaft):** [docker-compose.kafka.yml](docker-compose.kafka.yml)

### Key benefits (vs. traditional RDBMS / NoSQL)
- **Protects transaction latency & compute:** Slow downstream HTTP calls or Kafka blips **never** block or slow down payment approvals — external I/O is completely decoupled.
- **No lost or ghost alerts (strong consistency):** Because the stream row is emitted inside the same ACID commit as the fraud decision, rolled-back transactions don't emit false alerts, and committed blocks always emit.
- **Zero RAM bloat:** Unlike a table, a `STREAM` doesn't retain historical rows in memory — keeping the in-memory footprint lean.
- **Security & tamper protection:** Webhook payloads carry HMAC-SHA256 signatures (`X-VoltPay-Signature`), preventing spoofed downstream alerts.
- **No extra CDC infrastructure:** Built straight into SQL/XML instead of bolting on Debezium + log scrapers.

### Talking point you can say
> *"Notice how VoltDB handles both halves of the problem: it makes the sub-millisecond fraud decision inside the commit, and hands off alerting asynchronously through an export stream so slow webhooks or Kafka hiccups can never stall a customer’s payment."*

---

## Step 8 of 8 — Stress-Test Charts & Multi-Node `kfactor=1` HA

### What to do
1. Open the **Benchmark Lab** tab.
2. Run **two quick comparisons** to tell the scale story visually:
   - **Run 1:** `1,000 txns`, `8 workers`, **`0%` fraud**, **`0%` transfers**, `0` target TPS → click **Run Stress Test**.
   - **Run 2:** `1,000 txns`, `16 workers`, **`30%` fraud**, **`15%` cross-shard transfers** → click **Run Stress Test**.
3. Walk your audience through all **4 SVG charts** plus **Run History Comparison**:
   - **Throughput (TPS) Over Time** (shows steady sustained speed across all 10 buckets)
   - **Latency Percentile Curve** (`p50 → max`, highlighting tight tail latency)
   - **Decision Mix Donut** (`APPROVED` / `FLAGGED` / `BLOCKED` / `DECLINED`)
   - **Partition Load Balance** (even spread across `PARTITION #0` – `#3`)
   - *(Note that your Mac runs VoltDB under `linux/amd64` Docker emulation — native Linux servers run 10×–50× faster.)*
4. Click the **Cluster & HA** tab to show live `@SystemInformation` topology (`15.2.0 Developer Edition`, host, sites, `kfactor`), and point to the **3-Node `kfactor=1` HA** failover commands (`docker stop voltpay-voltdb-2` → cluster keeps serving with zero downtime).
5. *(Optional close)* Click **VoltDB Blueprint** to show the actual SQL, XML, and Java source side-by-side.

### Feature highlighted
- **Async Pipelined Client Throughput (`ProcedureCallback`)** + **Synchronous `kfactor=1` High Availability** with automatic multi-host client failover.

### What differentiates VoltDB
- Traditional RDBMSs choke under high concurrency because of lock waits, deadlocks, and random disk I/O — showing huge `p99` latency spikes right when traffic peaks. Many NoSQL systems stay fast only by dropping ACID or returning stale reads during node failures.
- **VoltDB pipelines thousands of in-flight procedure calls asynchronously** over binary wire protocol across lock-free partitions for flat, predictable `p95`/`p99` latency — while **`kfactor=1` synchronous replication** keeps **exact ACID state** alive even when a node dies mid-traffic.

### Code artifact used
- **Async pipelined benchmark (`ProcedureCallback`):** `runBenchmark(...)` in [src/main/java/com/voltpay/service/VoltDbPaymentEngine.java](src/main/java/com/voltpay/service/VoltDbPaymentEngine.java)
- **Custom SVG charts & run comparison UI:** `renderTpsLineChart`, `renderLatencyBarChart`, `renderDecisionDonut` in [src/main/resources/web/app.js](src/main/resources/web/app.js)
- **Multi-host HA cluster & failover config:** [docker-compose.ha.yml](docker-compose.ha.yml) & [voltdb/deployment-ha.xml](voltdb/deployment-ha.xml)
- **Live topology & K-safety probe:** `getClusterStatus()` calling `@SystemInformation` in [src/main/java/com/voltpay/service/VoltDbPaymentEngine.java](src/main/java/com/voltpay/service/VoltDbPaymentEngine.java)

### Key benefits (vs. traditional RDBMS / NoSQL)
- **Predictable tail latency (`p95`/`p99`):** Single-threaded, lock-free execution removes lock-wait spikes during traffic bursts — critical for payment SLAs.
- **Higher compute efficiency:** Async pipelining keeps CPU cores saturated instead of idling on network round trips or lock queues.
- **Zero-downtime resilience (`kfactor=1`):** Every partition has a live synchronous replica on a separate node; losing a node causes **zero data loss and zero manual failover**.
- **Fewer production errors:** Multi-host topology-aware client automatically routes around failed nodes, and deterministic stored procedures guarantee replicas never drift.

### Talking point you can say
> *"With async pipelining we get steady, predictable throughput and tight tail latency across every shard — and with `kfactor=1` across 3 nodes, we can kill a database node mid-burst without losing a single transaction or dropping a payment."*

---

## Quick Q&A Cheat Sheet

| Likely Audience Question | Crisp Answer |
| --- | --- |
| **Why does Kafka have a "Send Test Event" button?** | Only as a 1-click smoke test on that tab. Real `FLAGGED` / `BLOCKED` payments stream **automatically** with zero clicks. |
| **What systems does Kafka / Webhook notify right now?** | To keep the demo self-contained, Kafka feeds this dashboard's consumer (`voltpay-dashboard-consumer`) and Webhooks POST to `/api/webhook/sink` (HMAC-verified). In production, multiple consumers (ML, audit, SIEM) subscribe to Kafka, and Slack / PagerDuty / SMS URLs plug straight into **Webhook Target**. |
| **Why did opening `/api/webhook/sink` in a browser say `Method not allowed`?** | Because webhook receivers only accept HTTP `POST` (not browser `GET`). View received events in the **Built-in Sink Inbox** panel inside the **Kafka & Webhooks** tab. |
| **How does production Kafka export differ?** | Here we use the `file` CSV connector + `EventStreamBridge` tailer. In Volt Enterprise you set `type="kafka"` directly in `deployment.xml` so VoltDB streams straight to Kafka natively. |
| **Why is TPS lower on a MacBook?** | VoltDB runs inside Docker under `linux/amd64` emulation on Apple Silicon. On native Linux servers, single-partition throughput is dramatically higher (tens to hundreds of thousands of TPS per node). |
| **How do I prove which VoltDB version is running?** | Check the top-right badge (`VOLTDB LIVE · 15.2.0 Developer Edition`), the **Cluster & HA** tab, or run `exec @SystemInformation, OVERVIEW;` in the **Exports & SQL** tab. |

---

## Clean Shutdown & Reset

```bash
# Stop dashboard
# Press Ctrl + C in the dashboard terminal tab

# Stop VoltDB (keep data)
docker compose stop

# Full clean reset (fresh DB)
docker compose down -v
docker compose up -d && ./voltdb/init-db.sh
```
