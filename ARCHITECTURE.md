# VoltPay — Solution Architecture & Process Flows

This document explains how **VoltPay** works end-to-end and why it is designed around **VoltDB / Volt Active Data** architectural strengths (co-located partitioning, replicated tables, deterministic stored procedures, inline materialized views, TTL memory bounding, export streaming, and synchronous `kfactor=1` HA).

---

## 1. Solution Architecture Diagram

```mermaid
flowchart TB
    subgraph Client["Browser Client"]
        UI["VoltPay Web Dashboard (http://localhost:8090)\nOverview · ACID Lab · Rules/TTL · Streams · Cluster HA · Benchmark · SQL · Blueprint"]
    end

    subgraph Backend["Java 21 Backend (voltpay-showcase.jar)"]
        HTTP["HttpServer (Virtual Threads)\nApiHandler.java — REST API & Static UI"]
        HYB["HybridPaymentEngine.java\nAuto-connects live or falls back to Demo"]
        VCL["VoltDbPaymentEngine.java\nvoltdbclient 16.0.0 · Binary Wire Protocol\nSync calls + async ProcedureCallback"]
        DEMO["DemoPaymentEngine.java\nIn-memory 4-shard simulator (fallback)"]
        BR["EventStreamBridge.java\nAsync dispatcher + CSV export tailer\nHMAC-SHA256 signer"]
        SINK["Built-in Webhook Receiver\nPOST /api/webhook/sink"]
    end

    subgraph VoltCluster["Volt Active Data 15.2.0 Cluster (Docker, linux/amd64)"]
        direction TB
        N1["voltdb-node1 (:21212)\nPrimary & Replica Sites"]
        N2["voltdb-node2 (:21213, HA)\nOptional kfactor=1"]
        N3["voltdb-node3 (:21214, HA)\nOptional kfactor=1"]

        subgraph Engine["Inside Each Partition (Single-Threaded, Zero Locks)"]
            REP["Replicated Tables (every shard)\nmerchant_categories · fraud_rules"]
            PART["Partitioned Tables (ON account_id)\naccounts · transactions · fraud_alerts"]
            TTL["TTL Sliding Window (120s)\nvelocity_events"]
            MV["Inline Materialized Views\nmv_account_summary · mv_category_stats\nmv_alert_summary"]
            EXP["Export Stream\nfraud_event_stream -> fraud_export"]
            PROCS["Java Stored Procedures\nProcessPayment · TransferFunds\nToggleFraudRule · GetGlobalAnalytics"]
        end
    end

    subgraph Downstream["Downstream Event Consumers"]
        CSV["Rolling CSV Files\n./voltdb/export/*.csv"]
        KAFKA["Apache Kafka KRaft (:9092)\nTopic: voltpay.fraud.events\n(or local queue fallback)"]
        EXT["External Webhook URL\n(Slack / Discord / microservice)"]
    end

    UI -->|"REST JSON (polling + actions)"| HTTP
    HTTP --> HYB
    HTTP --> SINK
    HYB --> VCL
    HYB -.->|"If VoltDB offline"| DEMO
    HYB -->|"FLAGGED / BLOCKED events"| BR
    VCL -->|"Binary TCP (multi-host failover)"| N1
    VCL -.->|"HA failover"| N2
    VCL -.->|"HA failover"| N3
    N1 <-->|"Sync replication (k=1)"| N2
    N2 <-->|"Sync replication (k=1)"| N3
    N1 --> Engine
    EXP --> CSV
    CSV -->|"Tailed every 2s"| BR
    BR -->|"KafkaProducer / KafkaConsumer"| KAFKA
    BR -->|"Signed HTTP POST"| SINK
    BR -.->|"Optional external target"| EXT
```

### What Each Box Does

#### Browser Client
- **VoltPay Web Dashboard (`http://localhost:8090`):** The single-page web UI (8 tabs: Overview, Payments & ACID Lab, Fraud Rules & TTL, Kafka & Webhooks, Cluster & HA, Benchmark Lab, Exports & SQL, and Blueprint). It only communicates with the Java backend over HTTP/JSON.

#### Java 21 Backend (`voltpay-showcase.jar`)
- **`HttpServer` (`ApiHandler.java`):** Embedded web server on port `8090` using lightweight Java 21 virtual threads. Serves static UI files and exposes all `/api/*` endpoints.
- **`HybridPaymentEngine.java`:** Traffic switchboard. Routes to live VoltDB when reachable or falls back seamlessly to `DemoPaymentEngine`. Also forwards every `FLAGGED`/`BLOCKED` payment to `EventStreamBridge`.
- **`VoltDbPaymentEngine.java`:** Official VoltDB driver (`voltdbclient 16.0.0`). Communicates over VoltDB's binary TCP protocol (`:21212`), handles multi-host HA failover, runs sync calls for normal actions, and async pipelined bursts (`ProcedureCallback`) for benchmarks.
- **`DemoPaymentEngine.java`:** In-memory simulator mirroring 4 partitions, TTL eviction, materialized views, and export streaming when Docker VoltDB isn't running.
- **`EventStreamBridge.java`:** Async background messenger. Accepts fraud events from the app *and* tails VoltDB's CSV export folder every 2 seconds, signs payloads with HMAC-SHA256, publishes to Kafka, and sends HTTP POST webhooks without delaying payments.
- **Built-in Webhook Receiver (`POST /api/webhook/sink`):** Local receiving endpoint that verifies `X-VoltPay-Signature` and displays incoming alerts inside the **Built-in Sink Inbox** panel.

#### Volt Active Data 15.2.0 Cluster (Docker)
- **`voltdb-node1 (:21212)`:** Live VoltDB container hosting primary (and replica) execution sites.
- **`voltdb-node2 (:21213)` & `voltdb-node3 (:21214)` (Optional HA):** Extra nodes from `docker-compose.ha.yml`. With `kfactor=1`, every partition has a synchronous replica on another node so any 1 node can fail with zero downtime.
- **Inside Each Partition (Single-Threaded, Zero Locks):**
  - **Replicated Tables (`merchant_categories`, `fraud_rules`):** Full copies on every partition for zero-hop local RAM lookups.
  - **Partitioned Tables (`accounts`, `transactions`, `fraud_alerts`):** Hot data sharded by `account_id` so each customer's state stays on one thread.
  - **TTL Sliding Window (`velocity_events`):** Temporary 60s velocity-check rows auto-evicted after `120s` to keep RAM bounded.
  - **Inline Materialized Views (`mv_account_summary`, `mv_category_stats`, `mv_alert_summary`):** Pre-aggregated summaries updated synchronously on every `COMMIT`.
  - **Export Stream (`fraud_event_stream → fraud_export`):** Write-only chute pushing `FLAGGED`/`BLOCKED` rows out to CSV without retaining history in RAM.
  - **Java Stored Procedures (`ProcessPayment`, `TransferFunds`, `ToggleFraudRule`, `GetGlobalAnalytics`):** Business logic executed right inside the database next to the data.

#### Downstream Event Consumers
- **Rolling CSV Files (`./voltdb/export/*.csv`):** Local files where VoltDB writes exported fraud rows (`type="file"` in `deployment.xml`).
- **Apache Kafka KRaft (`:9092`, topic `voltpay.fraud.events`):** Durable event bus feeding this dashboard's `voltpay-dashboard-consumer` (and in production: ML, audit, SIEM tools). Falls back to an in-memory local queue if Kafka isn't running.
- **External Webhook URL:** Optional Slack, Discord, PagerDuty, `webhook.site`, or microservice URL configured in the UI to receive signed fraud alerts.

---

## 2. End-to-End Process Flow Diagram

Traces the three main runtime paths:
- **Flow A:** Single-Partition ACID Payment + Fraud Checks + Async Streaming
- **Flow B:** Multi-Partition Atomic Transfer (`TransferFunds`)
- **Flow C:** Zero-Downtime Fraud Rule Hot-Toggle (`ToggleFraudRule`)

```mermaid
sequenceDiagram
    autonumber
    actor User as User (Dashboard)
    participant API as Java 21 Backend<br/>(ApiHandler + HybridEngine)
    participant Shard as VoltDB Partition<br/>(Single-Threaded Site)
    participant MView as Materialized Views<br/>& Export Stream
    participant Bridge as EventStreamBridge<br/>(Kafka + Webhook)

    rect rgb(16, 42, 67)
    Note over User,Bridge: Flow A — Single-Partition ACID Payment (ProcessPayment)
    User->>API: POST /api/payments (accountId, merchant, category, country, amount)
    API->>Shard: Route by account_id -> ProcessPayment(...)
    Shard->>Shard: Read account + local replicated merchant_categories & fraud_rules
    Shard->>Shard: Query velocity_events (60s window, USING TTL 120s)
    Shard->>Shard: Evaluate rules & compute risk_score (0-100) using getTransactionTime()
    alt APPROVED or FLAGGED (sufficient balance)
        Shard->>Shard: Atomic debit accounts + insert velocity_events + insert transactions
    else BLOCKED (velocity burst or critical risk)
        Shard->>Shard: Keep balance unchanged + insert transactions (BLOCKED)
    end
    opt FLAGGED or BLOCKED
        Shard->>Shard: Insert fraud_alerts row
        Shard->>MView: Emit row to fraud_event_stream -> CSV export
    end
    Shard->>MView: Synchronously update mv_account_summary, mv_category_stats, mv_alert_summary
    Shard-->>API: Return decision, riskScore, newBalance, windowCount, latency
    API-->>User: JSON response (displayed immediately in UI)
    par Async Downstream Streaming
        API->>Bridge: publishFraudEvent()
        Bridge->>Bridge: Produce & consume Kafka (voltpay.fraud.events)
        Bridge->>Bridge: POST JSON + X-VoltPay-Signature (HMAC-SHA256) to webhook
    end
    end

    rect rgb(20, 48, 45)
    Note over User,Shard: Flow B — Multi-Partition Atomic Transfer (TransferFunds)
    User->>API: POST /api/transfers (fromAccountId, toAccountId, amount)
    API->>Shard: Call TransferFunds (coordinated across source & target partitions)
    Shard->>Shard: Validate balances on both accounts under serializable isolation
    Shard->>Shard: Atomic debit source + credit target + insert TRANSFER_OUT / TRANSFER_IN
    Shard-->>API: Commit result (both new balances + crossPartition flag)
    API-->>User: JSON confirmation
    end

    rect rgb(54, 41, 20)
    Note over User,Shard: Flow C — Zero-Downtime Fraud Rule Hot-Toggle (ToggleFraudRule)
    User->>API: PUT /api/rules/{ruleId} (enabled, thresholdValue)
    API->>Shard: Update replicated fraud_rules table across ALL partitions
    Shard-->>API: Updated rule row (effective on very next ProcessPayment)
    API-->>User: Confirmation toast
    end
```

### Step-by-Step Walkthrough (Matches Diagram Numbers 1–25)

#### Flow A — Single-Partition ACID Payment (`ProcessPayment`)
1. **User submits a payment:** Clicking *Execute ProcessPayment* sends `POST /api/payments` with the account, merchant, category, country, and amount.
2. **Route to the owning partition:** The backend invokes `ProcessPayment`; VoltDB routes it directly to the single partition owning that `account_id`.
3. **Local RAM reads:** Reads the `accounts` row plus local replicated copies of `merchant_categories` and `fraud_rules` (zero network hops).
4. **Sliding-window lookup:** Queries `velocity_events` for count and total spend in the last 60 seconds.
5. **Deterministic risk scoring:** Uses VoltDB's cluster-safe `getTransactionTime()` to evaluate enabled rules and calculate `risk_score` (`0–100`).
6. **If `APPROVED` or `FLAGGED` (sufficient balance):** Atomically debits `accounts`, inserts a row into `velocity_events`, and records the transaction. *(Only Step 6 or Step 7 runs.)*
7. **If `BLOCKED` (burst or critical risk):** Leaves balance unchanged and logs the attempt in `transactions` as `BLOCKED`.
8. **Create fraud alert (`FLAGGED`/`BLOCKED` only):** Inserts an alert row into `fraud_alerts` with severity, rule ID, and reason.
9. **Emit to export stream (`FLAGGED`/`BLOCKED` only):** Writes the event into `fraud_event_stream`, which VoltDB exports to CSV.
10. **Update dashboards inline:** Synchronously updates `mv_account_summary`, `mv_category_stats`, and `mv_alert_summary` inside the exact same `COMMIT`.
11. **Return result from VoltDB:** Sends back decision, risk score, updated balance, window count, and latency.
12. **Respond to user:** Browser updates immediately — the customer never waits for Steps 13–15.
13. **Trigger async streaming (parallel):** Hands `FLAGGED`/`BLOCKED` events to `EventStreamBridge` in the background.
14. **Kafka publish & consume:** Publishes JSON to `voltpay.fraud.events` and reads it back into the **Kafka & Webhooks** tab.
15. **Signed webhook delivery:** Signs payload with HMAC-SHA256 (`X-VoltPay-Signature`) and POSTs to `/api/webhook/sink` (or your configured external URL).

#### Flow B — Multi-Partition Atomic Transfer (`TransferFunds`)
16. **User requests a transfer:** Clicking *Execute Atomic Transfer* sends `POST /api/transfers`.
17. **Coordinate across partitions:** Backend calls `TransferFunds`; VoltDB coordinates across both source and destination partitions.
18. **Validate both accounts safely:** Under strict serializable isolation, confirms both accounts exist and source balance is sufficient.
19. **All-or-nothing move:** Debits sender, credits receiver, and inserts `TRANSFER_OUT` and `TRANSFER_IN` rows atomically.
20. **Return commit confirmation:** Returns both updated balances and whether the transfer crossed partitions.
21. **Display confirmation:** Backend returns the JSON summary to the UI.

#### Flow C — Zero-Downtime Fraud Rule Hot-Toggle (`ToggleFraudRule`)
22. **User updates a rule:** Toggling a switch or editing a threshold sends `PUT /api/rules/{ruleId}`.
23. **Update all partition copies:** `ToggleFraudRule` updates the replicated `fraud_rules` table atomically across **every** partition.
24. **Confirm updated rule:** Returns the saved rule — active immediately on the very next `ProcessPayment` (no restart).
25. **Show toast:** Dashboard displays confirmation.

---

## 3. Entity-Relationship Diagram (ERD)

> **VoltDB note:** VoltDB intentionally omits enforced `FOREIGN KEY` constraints so partitions stay independent and lock-free. Relationships below are **logical relationships enforced atomically inside Java stored procedures** (`ProcessPayment` and `TransferFunds`).

```mermaid
erDiagram
    ACCOUNTS {
        BIGINT account_id PK "Partition key"
        VARCHAR holder_name
        VARCHAR email
        VARCHAR tier "STANDARD | GOLD | ENTERPRISE"
        VARCHAR home_country
        BIGINT balance_cents
        BIGINT daily_limit_cents
        VARCHAR status "ACTIVE | FROZEN"
        TIMESTAMP created_at
    }

    TRANSACTIONS {
        BIGINT account_id PK "Partition key (co-located)"
        VARCHAR tx_id PK
        BIGINT counterparty_id "Transfer target account_id"
        VARCHAR merchant_name
        VARCHAR category_code "Logical ref to merchant_categories"
        VARCHAR country_code
        BIGINT amount_cents
        VARCHAR tx_type "PAYMENT | TRANSFER_OUT | TRANSFER_IN"
        VARCHAR decision "APPROVED | FLAGGED | BLOCKED | DECLINED"
        INTEGER risk_score
        VARCHAR triggered_rules
        INTEGER latency_micros
        TIMESTAMP created_at
    }

    VELOCITY_EVENTS {
        BIGINT account_id PK "Partition key (co-located)"
        VARCHAR event_id PK
        BIGINT amount_cents
        VARCHAR country_code
        TIMESTAMP event_ts "USING TTL 120 SECONDS"
    }

    FRAUD_ALERTS {
        BIGINT account_id PK "Partition key (co-located)"
        VARCHAR alert_id PK
        VARCHAR tx_id "Logical ref to transactions"
        VARCHAR severity "MEDIUM | HIGH | CRITICAL"
        VARCHAR rule_id "Logical ref to fraud_rules"
        VARCHAR reason
        BIGINT amount_cents
        VARCHAR status "OPEN"
        TIMESTAMP created_at
    }

    MERCHANT_CATEGORIES {
        VARCHAR category_code PK "REPLICATED on all shards"
        VARCHAR display_name
        TINYINT is_high_risk
        INTEGER risk_score_base
    }

    FRAUD_RULES {
        VARCHAR rule_id PK "REPLICATED on all shards"
        VARCHAR rule_name
        VARCHAR description
        BIGINT threshold_value
        VARCHAR action "FLAG | BLOCK"
        TINYINT is_enabled
        TIMESTAMP updated_at
    }

    FRAUD_EVENT_STREAM {
        VARCHAR event_id "EXPORT STREAM -> fraud_export"
        BIGINT account_id "Partition key"
        VARCHAR tx_id
        VARCHAR decision "FLAGGED | BLOCKED"
        INTEGER risk_score
        BIGINT amount_cents
        VARCHAR country_code
        VARCHAR merchant_name
        VARCHAR triggered_rules
        TIMESTAMP event_ts
    }

    MV_ACCOUNT_SUMMARY {
        BIGINT account_id PK "Materialized View"
        VARCHAR decision PK
        BIGINT tx_count "COUNT(*)"
        BIGINT total_amount_cents "SUM(amount_cents)"
    }

    MV_CATEGORY_STATS {
        VARCHAR category_code PK "Materialized View"
        VARCHAR decision PK
        BIGINT tx_count "COUNT(*)"
        BIGINT total_amount_cents "SUM(amount_cents)"
    }

    MV_ALERT_SUMMARY {
        VARCHAR severity PK "Materialized View"
        VARCHAR rule_id PK
        BIGINT alert_count "COUNT(*)"
        BIGINT total_amount_cents "SUM(amount_cents)"
    }

    ACCOUNTS ||--o{ TRANSACTIONS : "co-located on account_id"
    ACCOUNTS ||--o{ VELOCITY_EVENTS : "co-located on account_id"
    ACCOUNTS ||--o{ FRAUD_ALERTS : "co-located on account_id"
    ACCOUNTS ||--o{ FRAUD_EVENT_STREAM : "emits FLAGGED/BLOCKED"
    ACCOUNTS |o--o{ TRANSACTIONS : "counterparty_id (transfers)"
    TRANSACTIONS ||--o| FRAUD_ALERTS : "triggers alert"
    TRANSACTIONS ||--o| FRAUD_EVENT_STREAM : "exports event"
    MERCHANT_CATEGORIES ||--o{ TRANSACTIONS : "local replicated lookup"
    FRAUD_RULES ||--o{ FRAUD_ALERTS : "rule_id fired"
    TRANSACTIONS ||..o{ MV_ACCOUNT_SUMMARY : "inline agg on COMMIT"
    TRANSACTIONS ||..o{ MV_CATEGORY_STATS : "inline agg on COMMIT"
    FRAUD_ALERTS ||..o{ MV_ALERT_SUMMARY : "inline agg on COMMIT"
```

### Data Placement Summary

| Object | VoltDB Type | Key / Distribution | Role |
| --- | --- | --- | --- |
| `accounts`, `transactions`, `velocity_events`, `fraud_alerts` | **Partitioned Tables** | Co-located on `account_id` | Hot transactional state executed lock-free on 1 partition |
| `merchant_categories`, `fraud_rules` | **Replicated Tables** | Full copy on every partition | Zero-hop local reads during fraud scoring |
| `velocity_events` | **TTL Table** | `USING TTL 120 SECONDS ON event_ts` | Auto-expiring 60s sliding-window velocity memory |
| `mv_account_summary`, `mv_category_stats`, `mv_alert_summary` | **Materialized Views** | Maintained synchronously on `COMMIT` | Instant O(1) analytics & dashboard reads |
| `fraud_event_stream` | **Export Stream** | `EXPORT TO TARGET fraud_export` | Write-only pipeline out to CSV → Kafka / Webhooks |

---

## 4. Why This Architecture Is Fast (VoltDB Design Principles)

| Layer | Design Choice | Why It Matters |
| --- | --- | --- |
| **Partition Key** | `accounts`, `transactions`, `velocity_events`, and `fraud_alerts` all shard on `account_id` | `ProcessPayment` touches **one partition thread** — zero locks, zero two-phase commit |
| **Reference Data** | `merchant_categories` and `fraud_rules` are replicated to every partition | Rule & category reads stay **100% local** with zero cross-node network hops |
| **Determinism** | Stored procedures use `this.getTransactionTime()` instead of `System.currentTimeMillis()` | Every replica (`kfactor=1`) produces **bit-for-bit identical** state |
| **Bounded RAM** | `velocity_events` uses `USING TTL 120 SECONDS` | Old sliding-window rows auto-evict without manual cleanup jobs |
| **Live Analytics** | `mv_account_summary`, `mv_category_stats`, `mv_alert_summary` | Updated **inline on COMMIT** so dashboard reads avoid full table scans |
| **Downstream Sync** | `fraud_event_stream` → CSV tailer → Kafka & HMAC webhooks | Keeps slow external I/O **completely off** the sub-millisecond transaction path |
| **High Availability** | 3-node `kfactor=1` Docker Compose cluster ([docker-compose.ha.yml](docker-compose.ha.yml)) | Replicates every partition across 2 nodes with multi-host client failover |

---

## 5. Key Source Files

- **Backend Entry & HTTP Server:** [Main.java](src/main/java/com/voltpay/Main.java), [ApiHandler.java](src/main/java/com/voltpay/api/ApiHandler.java)
- **Engines:** [HybridPaymentEngine.java](src/main/java/com/voltpay/service/HybridPaymentEngine.java), [VoltDbPaymentEngine.java](src/main/java/com/voltpay/service/VoltDbPaymentEngine.java), [DemoPaymentEngine.java](src/main/java/com/voltpay/service/DemoPaymentEngine.java)
- **Kafka & Webhook Bridge:** [EventStreamBridge.java](src/main/java/com/voltpay/service/EventStreamBridge.java)
- **VoltDB Schema & Stored Procedures:** [schema.sql](voltdb/schema.sql), [ProcessPayment.java](voltdb/procedures/src/main/java/com/voltpay/procs/ProcessPayment.java), [TransferFunds.java](voltdb/procedures/src/main/java/com/voltpay/procs/TransferFunds.java)
- **Docker & Deployments:** [docker-compose.yml](docker-compose.yml), [docker-compose.ha.yml](docker-compose.ha.yml), [docker-compose.kafka.yml](docker-compose.kafka.yml), [deployment.xml](voltdb/deployment.xml), [deployment-ha.xml](voltdb/deployment-ha.xml)
