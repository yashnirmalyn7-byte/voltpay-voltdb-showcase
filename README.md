# VoltPay — Real-Time FinTech Payments & Fraud Showcase for VoltDB

An interactive **Java 21 + Maven** application with a live web console that showcases core **VoltDB / Volt Active Data** features through a real-time payments & fraud-detection engine.

> 📐 **See [ARCHITECTURE.md](ARCHITECTURE.md)** for full **Solution Architecture**, **Process Flow**, and **ERD** Mermaid diagrams, and **[DEMO_SCRIPT.md](DEMO_SCRIPT.md)** for the complete **8-step live presenter script**.

It works in **two seamless modes**:
1. **Live VoltDB Mode** — Connects to a VoltDB cluster (`localhost:21212` or multi-node HA hosts) via `org.voltdb:voltdbclient` binary wire protocol, invokes native Java stored procedures, runs async pipelined benchmarks with `ProcedureCallback`, executes `@AdHoc` SQL, inspects live cluster topology & K-safety, and bridges CSV exports to Kafka & Webhooks.
2. **Built-in Demo Simulator Mode** — Automatically activates when VoltDB isn't running so you can explore every tab immediately. It mirrors VoltDB's 4 single-threaded partition executors, replicated reference tables, background TTL eviction sweeper, inline materialized views, cross-partition ACID transfers, and export streaming.

---

## VoltDB Features Showcased

| Feature | Where in Repo | How to See It in the UI |
| --- | --- | --- |
| **Replicated Tables** (`merchant_categories`, `fraud_rules`) | [schema.sql](voltdb/schema.sql) | **Fraud Rules & TTL** tab — toggle rules live across all partitions with zero downtime |
| **Co-Located Partitioning** (`ON COLUMN account_id`) | [schema.sql](voltdb/schema.sql) | **Overview & Partitions** tab — live partition heatmap & account shard badges |
| **Single-Partition ACID Procedure** (`ProcessPayment`) | [ProcessPayment.java](voltdb/procedures/src/main/java/com/voltpay/procs/ProcessPayment.java) | **Payments & ACID Lab** — try *Normal Coffee*, *High-Value Crypto*, or *Burst 6× Velocity Attack* |
| **Multi-Partition ACID Procedure** (`TransferFunds`) | [TransferFunds.java](voltdb/procedures/src/main/java/com/voltpay/procs/TransferFunds.java) | **Payments & ACID Lab** — transfer between accounts on different partitions atomically |
| **Deterministic Replication Safety** (`getTransactionTime()`) | [ProcessPayment.java](voltdb/procedures/src/main/java/com/voltpay/procs/ProcessPayment.java) | **VoltDB Blueprint** tab — inspect cluster-safe deterministic procedure code |
| **Materialized Views** (`mv_account_summary`, `mv_category_stats`, `mv_alert_summary`) | [schema.sql](voltdb/schema.sql) | **Overview** bars & **Exports & SQL** tab — instant inline O(1) aggregations |
| **Automatic Data Expiration** (`USING TTL 120 SECONDS`) | [schema.sql](voltdb/schema.sql) | **Fraud Rules & TTL** tab — watch active `velocity_events` rows count down and expire |
| **Real-Time Export Stream** (`EXPORT TO TARGET fraud_export`) | [deployment.xml](voltdb/deployment.xml) | **Exports & SQL** tab — live CSV lines streamed for `FLAGGED` / `BLOCKED` transactions |
| **Live Kafka & HMAC Webhook Consumer** | [EventStreamBridge.java](src/main/java/com/voltpay/service/EventStreamBridge.java) | **Kafka & Webhooks** tab — Kafka topic `voltpay.fraud.events`, signed POST deliveries, built-in inbox & external URL support |
| **3-Node `kfactor=1` HA Cluster** | [docker-compose.ha.yml](docker-compose.ha.yml) | **Cluster & HA** tab — live `@SystemInformation` node topology, K-safety status & failover commands |
| **Custom Stress-Test SVG Charts** | [app.js](src/main/resources/web/app.js) | **Benchmark Lab** tab — TPS over time, p50–max latency curve, decision donut, shard balance & run history comparison |
| **Ad-Hoc SQL** (`@AdHoc`) | [VoltDbPaymentEngine.java](src/main/java/com/voltpay/service/VoltDbPaymentEngine.java) | **Exports & SQL** tab — query tables, materialized views & `@SystemInformation` directly |

---

## Quick Start

### 1. Launch VoltDB 15.2.0 Developer Edition (Single-Node)
```bash
docker compose up -d
./voltdb/init-db.sh
```
*(Place your VoltDB license at `./license.xml` — gitignored — or set `VOLTDB_LICENSE=/path/to/license.xml`.)*

### 2. Start the VoltPay Dashboard
```bash
./start.sh
```
Open **http://localhost:8090** — the top-right badge will show **`VOLTDB LIVE · 15.2.0 Developer Edition`** (or **`DEMO SIMULATOR`** if VoltDB isn't running).

### 3. Optional: Real Apache Kafka (KRaft Mode)
```bash
docker compose -f docker-compose.kafka.yml up -d
```
Click **Connect Kafka** inside the **Kafka & Webhooks** tab to switch from the local queue to real Kafka topic `voltpay.fraud.events` on `localhost:9092`.

### 4. Optional: 3-Node `kfactor=1` High-Availability Cluster
Replaces the single-node container with 3 synchronous VoltDB 15.2.0 nodes (survives any 1-node crash with zero downtime and zero data loss):
```bash
docker compose down -v
docker compose -f docker-compose.ha.yml up -d
VOLTDB_CONTAINER=voltpay-voltdb-1 ./voltdb/init-db.sh
VOLTDB_HOSTS=127.0.0.1:21212,127.0.0.1:21213,127.0.0.1:21214 ./start.sh
```
Test live failover anytime:
```bash
docker stop voltpay-voltdb-2   # Cluster stays UP & serving!
docker start voltpay-voltdb-2  # Rejoins automatically!
```

---

## Checking Your VoltDB Version

- **Dashboard header:** Shows `VOLTDB LIVE · 15.2.0 Developer Edition`.
- **Cluster & HA tab:** Displays live `@SystemInformation` version, edition, node count, `kfactor`, and sites per host.
- **CLI:**
  ```bash
  docker exec voltpay-voltdb sqlcmd --query="exec @SystemInformation, OVERVIEW;" | grep -E "VERSION|BUILD|EDITION"
  ```

---

## Environment Variables

| Variable | Default | Description |
| --- | --- | --- |
| `VOLTDB_HOST` | `127.0.0.1` | Single VoltDB host |
| `VOLTDB_PORT` | `21212` | VoltDB client binary protocol port |
| `VOLTDB_HOSTS` | `$VOLTDB_HOST:$VOLTDB_PORT` | Comma-separated host:port list for multi-node HA failover |
| `VOLTDB_LICENSE` | `./license.xml` | License path mounted into Docker (gitignored) |
| `APP_PORT` | `8090` | Web dashboard HTTP port |
| `DEMO_MODE` | `false` | Set `true` to force Demo Simulator mode |
| `VOLTDB_PARTITIONS` | `4` | Partition count shown / simulated |
| `VOLTDB_TTL_SECONDS` | `120` | TTL seconds for `velocity_events` |
| `KAFKA_BOOTSTRAP_SERVERS` | `127.0.0.1:9092` | Optional Kafka broker address |
| `KAFKA_TOPIC` | `voltpay.fraud.events` | Kafka topic name |
| `WEBHOOK_SECRET` | *(random per run)* | HMAC-SHA256 signing secret for webhooks |

---

## Notes on VoltDB Versions

- `docker-compose.yml` and `docker-compose.ha.yml` use the official **`voltactivedata/volt-developer-edition:15.2.0_voltdb`** image (`linux/amd64`; enable Rosetta emulation on Apple Silicon Docker Desktop for best speed).
- `voltdb/init-db.sh` extracts the exact server API JARs from the running container and compiles all 8 stored procedures on your host JDK 21 (`--release 11`) because the official `15.2.0` container is a slim JRE image.
- Export targets in [voltdb/deployment.xml](voltdb/deployment.xml) and [voltdb/deployment-ha.xml](voltdb/deployment-ha.xml) use the built-in `file` CSV connector, tailed by `EventStreamBridge` into Kafka and HMAC-signed webhooks.
