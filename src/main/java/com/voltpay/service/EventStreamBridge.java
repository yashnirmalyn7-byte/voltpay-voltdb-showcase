package com.voltpay.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.voltpay.config.AppConfig;
import com.voltpay.model.Models.*;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Stream;

/**
 * Live downstream event consumer & dispatcher for VoltPay fraud events.
 *
 * Bridges FLAGGED / BLOCKED events (from both live API calls and VoltDB's
 * rolling CSV export files in ./voltdb/export/) into:
 *  1) A real async HTTP Webhook dispatcher with HMAC-SHA256 signatures
 *     (defaults to the built-in sink at /api/webhook/sink, or any external URL)
 *  2) A real Apache Kafka Producer + Consumer on topic `voltpay.fraud.events`
 *     when a broker is reachable, with automatic graceful local fallback.
 */
public class EventStreamBridge {

    private final AppConfig config;
    private final ObjectMapper mapper = new ObjectMapper();
    private final HttpClient httpClient = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(2))
            .build();
    private final ExecutorService dispatchPool = Executors.newVirtualThreadPerTaskExecutor();
    private final ScheduledExecutorService tailer = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "voltpay-export-tailer");
        t.setDaemon(true);
        return t;
    });

    // Webhook state
    private volatile String webhookUrl;
    private volatile boolean webhookEnabled = true;
    private final AtomicLong webhookSent = new AtomicLong();
    private final AtomicLong webhookDelivered = new AtomicLong();
    private final AtomicLong webhookFailed = new AtomicLong();
    private final AtomicLong webhookTotalLatMs = new AtomicLong();
    private final ConcurrentLinkedDeque<WebhookDeliveryView> webhookDeliveries = new ConcurrentLinkedDeque<>();
    private final ConcurrentLinkedDeque<WebhookInboxItem> webhookInbox = new ConcurrentLinkedDeque<>();

    // Kafka state
    private volatile String kafkaBootstrap;
    private volatile boolean kafkaLive = false;
    private volatile String kafkaStatusMsg = "Local topic consumer active (start docker-compose.kafka.yml for real Kafka)";
    private volatile KafkaProducer<String, String> producer;
    private volatile Thread consumerThread;
    private final AtomicBoolean consumerRunning = new AtomicBoolean(false);
    private final AtomicLong kafkaProduced = new AtomicLong();
    private final AtomicLong kafkaConsumed = new AtomicLong();
    private final AtomicLong localOffset = new AtomicLong(0);
    private final ConcurrentLinkedDeque<KafkaMessageView> kafkaMessages = new ConcurrentLinkedDeque<>();

    // Export CSV tailing state
    private final Path exportDir = Paths.get("voltdb", "export");
    private final ConcurrentHashMap<Path, Long> fileLineOffsets = new ConcurrentHashMap<>();
    private final AtomicLong csvLinesIngested = new AtomicLong();

    private static final int MAX_ITEMS = 80;

    public EventStreamBridge(AppConfig config) {
        this.config = config;
        this.webhookUrl = "http://127.0.0.1:" + config.httpPort() + "/api/webhook/sink";
        this.kafkaBootstrap = config.kafkaBootstrap();

        // Try connecting to Kafka quietly on boot (fast 400ms TCP probe)
        tryConnectKafka(false);

        // Tail real VoltDB CSV exports every 2s so direct VoltDB exports also flow in
        this.tailer.scheduleAtFixedRate(this::pollExportCsvFiles, 2, 2, TimeUnit.SECONDS);
    }

    public synchronized boolean tryConnectKafka(boolean throwOnFail) {
        closeKafka();
        String[] parts = kafkaBootstrap.split(",")[0].trim().split(":");
        String host = parts[0];
        int port = parts.length > 1 ? Integer.parseInt(parts[1]) : 9092;

        if (!tcpReachable(host, port, 400)) {
            kafkaLive = false;
            kafkaStatusMsg = "Kafka not reachable at " + kafkaBootstrap + " — using local topic consumer queue.";
            if (throwOnFail) {
                throw new RuntimeException("Kafka broker not reachable at " + kafkaBootstrap
                        + ". Start it with `docker compose -f docker-compose.kafka.yml up -d`.");
            }
            return false;
        }

        try {
            Properties prodProps = new Properties();
            prodProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaBootstrap);
            prodProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
            prodProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
            prodProps.put(ProducerConfig.ACKS_CONFIG, "1");
            prodProps.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, "3000");
            prodProps.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, "3000");
            this.producer = new KafkaProducer<>(prodProps);

            consumerRunning.set(true);
            final String topic = config.kafkaTopic();
            final String bootstrap = kafkaBootstrap;
            this.consumerThread = Thread.ofPlatform().daemon(true).name("voltpay-kafka-consumer").start(() -> {
                Properties consProps = new Properties();
                consProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
                consProps.put(ConsumerConfig.GROUP_ID_CONFIG, "voltpay-dashboard-consumer");
                consProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
                consProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
                consProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest");
                consProps.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "true");

                try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consProps)) {
                    consumer.subscribe(Collections.singletonList(topic));
                    while (consumerRunning.get()) {
                        ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(400));
                        for (ConsumerRecord<String, String> rec : records) {
                            kafkaConsumed.incrementAndGet();
                            kafkaMessages.addFirst(new KafkaMessageView(
                                    rec.topic(), rec.partition(), rec.offset(),
                                    rec.key(), rec.value(), rec.timestamp(), "KAFKA_LIVE"
                            ));
                            trim(kafkaMessages);
                        }
                    }
                } catch (Exception e) {
                    kafkaStatusMsg = "Kafka consumer stopped: " + e.getMessage();
                    kafkaLive = false;
                }
            });

            kafkaLive = true;
            kafkaStatusMsg = "Connected to live Apache Kafka at " + kafkaBootstrap + " (topic: " + topic + ").";
            return true;
        } catch (Exception e) {
            closeKafka();
            kafkaLive = false;
            kafkaStatusMsg = "Kafka connection error: " + e.getMessage();
            if (throwOnFail) throw new RuntimeException(kafkaStatusMsg, e);
            return false;
        }
    }

    public void updateWebhookConfig(WebhookConfigRequest req) {
        if (req.url() != null && !req.url().isBlank()) {
            URI uri = URI.create(req.url().trim());
            if (!"http".equalsIgnoreCase(uri.getScheme()) && !"https".equalsIgnoreCase(uri.getScheme())) {
                throw new IllegalArgumentException("Webhook URL must start with http:// or https://");
            }
            this.webhookUrl = req.url().trim();
        }
        this.webhookEnabled = req.enabled();
    }

    public void publishFraudEvent(PaymentResult res, PaymentRequest req, String source) {
        if (!res.exported() && !"FLAGGED".equals(res.decision()) && !"BLOCKED".equals(res.decision())) {
            return;
        }
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("eventId", res.txId() + "-e");
        payload.put("source", source);
        payload.put("txId", res.txId());
        payload.put("accountId", res.accountId());
        payload.put("partitionId", res.partitionId());
        payload.put("merchantName", req.merchantName());
        payload.put("categoryCode", req.categoryCode());
        payload.put("countryCode", req.countryCode());
        payload.put("amountCents", req.amountCents());
        payload.put("decision", res.decision());
        payload.put("riskScore", res.riskScore());
        payload.put("triggeredRules", res.triggeredRules());
        payload.put("reason", res.reason());
        payload.put("timestamp", Instant.now().toString());
        dispatchPayload(String.valueOf(res.accountId()), payload);
    }

    public void sendTestEvent() {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("eventId", "TEST-" + System.currentTimeMillis());
        payload.put("source", "MANUAL_TEST");
        payload.put("txId", "TEST-TX");
        payload.put("accountId", 1001L);
        payload.put("partitionId", 1);
        payload.put("merchantName", "CoinSwift Exchange");
        payload.put("categoryCode", "CRYPTO");
        payload.put("countryCode", "NG");
        payload.put("amountCents", 320000L);
        payload.put("decision", "BLOCKED");
        payload.put("riskScore", 98);
        payload.put("triggeredRules", "HIGH_AMOUNT,HIGH_RISK_MCC,GEO_MISMATCH,CRITICAL_SCORE");
        payload.put("reason", "Manual test event dispatched from VoltPay Streams Lab");
        payload.put("timestamp", Instant.now().toString());
        dispatchPayload("1001", payload);
    }

    public void recordWebhookInbox(String signatureHeader, String body) {
        boolean verified = false;
        try {
            String expected = hmacSha256(body, config.webhookSecret());
            verified = signatureHeader != null && signatureHeader.equals("sha256=" + expected);
        } catch (Exception ignored) {}
        webhookInbox.addFirst(new WebhookInboxItem(
                "IN-" + (1000 + webhookInbox.size()),
                Instant.now().toEpochMilli(),
                verified,
                signatureHeader == null ? "" : signatureHeader,
                body
        ));
        trim(webhookInbox);
    }

    private void dispatchPayload(String key, Map<String, Object> payload) {
        dispatchPool.submit(() -> {
            String json;
            try {
                json = mapper.writeValueAsString(payload);
            } catch (Exception e) {
                return;
            }
            publishToKafka(key, json, payload);
            if (webhookEnabled) {
                deliverWebhook(key, json);
            }
        });
    }

    private void publishToKafka(String key, String json, Map<String, Object> payload) {
        KafkaProducer<String, String> prod = this.producer;
        String topic = config.kafkaTopic();
        if (kafkaLive && prod != null) {
            try {
                prod.send(new ProducerRecord<>(topic, key, json));
                kafkaProduced.incrementAndGet();
                return;
            } catch (Exception e) {
                kafkaStatusMsg = "Kafka produce failed, falling back to local queue: " + e.getMessage();
            }
        }
        // Local in-memory Kafka topic mirror when broker isn't running
        long off = localOffset.getAndIncrement();
        int part = Math.floorMod(key.hashCode(), Math.max(1, config.partitionCount()));
        kafkaProduced.incrementAndGet();
        kafkaConsumed.incrementAndGet();
        kafkaMessages.addFirst(new KafkaMessageView(
                topic, part, off, key, json, System.currentTimeMillis(), "LOCAL_QUEUE"
        ));
        trim(kafkaMessages);
    }

    private void deliverWebhook(String key, String json) {
        String target = this.webhookUrl;
        long t0 = System.nanoTime();
        webhookSent.incrementAndGet();
        try {
            String sig = "sha256=" + hmacSha256(json, config.webhookSecret());
            HttpRequest request = HttpRequest.newBuilder()
                    .uri(URI.create(target))
                    .timeout(Duration.ofSeconds(4))
                    .header("Content-Type", "application/json")
                    .header("X-VoltPay-Event", "fraud.alert")
                    .header("X-VoltPay-Partition-Key", key)
                    .header("X-VoltPay-Signature", sig)
                    .POST(HttpRequest.BodyPublishers.ofString(json, StandardCharsets.UTF_8))
                    .build();
            HttpResponse<String> resp = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
            long latMs = Math.max(1, (System.nanoTime() - t0) / 1_000_000L);
            webhookTotalLatMs.addAndGet(latMs);
            boolean ok = resp.statusCode() >= 200 && resp.statusCode() < 300;
            if (ok) webhookDelivered.incrementAndGet();
            else webhookFailed.incrementAndGet();
            webhookDeliveries.addFirst(new WebhookDeliveryView(
                    "WH-" + webhookSent.get(), target, resp.statusCode(), ok, latMs,
                    Instant.now().toEpochMilli(), json, ok ? "" : ("HTTP " + resp.statusCode())
            ));
        } catch (Exception e) {
            long latMs = Math.max(1, (System.nanoTime() - t0) / 1_000_000L);
            webhookFailed.incrementAndGet();
            webhookDeliveries.addFirst(new WebhookDeliveryView(
                    "WH-" + webhookSent.get(), target, 0, false, latMs,
                    Instant.now().toEpochMilli(), json, e.getMessage() == null ? "Delivery failed" : e.getMessage()
            ));
        }
        trim(webhookDeliveries);
    }

    private void pollExportCsvFiles() {
        if (!Files.isDirectory(exportDir)) return;
        try (Stream<Path> files = Files.list(exportDir)) {
            List<Path> csvFiles = files
                    .filter(p -> p.getFileName().toString().endsWith(".csv"))
                    .toList();
            for (Path p : csvFiles) {
                List<String> lines = Files.readAllLines(p, StandardCharsets.UTF_8);
                long seen = fileLineOffsets.getOrDefault(p, (long) lines.size());
                if (lines.size() > seen) {
                    for (int i = (int) seen; i < lines.size(); i++) {
                        String line = lines.get(i).trim();
                        if (line.isEmpty()) continue;
                        csvLinesIngested.incrementAndGet();
                        Map<String, Object> payload = new LinkedHashMap<>();
                        payload.put("source", "VOLTDB_CSV_EXPORT");
                        payload.put("file", p.getFileName().toString());
                        payload.put("rawCsv", line);
                        payload.put("timestamp", Instant.now().toString());
                        dispatchPayload("csv-" + i, payload);
                    }
                    fileLineOffsets.put(p, (long) lines.size());
                } else {
                    fileLineOffsets.putIfAbsent(p, (long) lines.size());
                }
            }
        } catch (Exception ignored) {}
    }

    public StreamStatusPayload getStatus() {
        long sent = webhookSent.get();
        double avgLat = sent == 0 ? 0.0 : (double) webhookTotalLatMs.get() / sent;
        return new StreamStatusPayload(
                kafkaLive ? "KAFKA_LIVE" : "LOCAL_QUEUE",
                kafkaLive,
                kafkaBootstrap,
                config.kafkaTopic(),
                kafkaStatusMsg,
                kafkaProduced.get(),
                kafkaConsumed.get(),
                webhookEnabled,
                webhookUrl,
                sent,
                webhookDelivered.get(),
                webhookFailed.get(),
                avgLat,
                csvLinesIngested.get(),
                new ArrayList<>(kafkaMessages),
                new ArrayList<>(webhookDeliveries),
                new ArrayList<>(webhookInbox)
        );
    }

    private static boolean tcpReachable(String host, int port, int timeoutMs) {
        try (Socket s = new Socket()) {
            s.connect(new InetSocketAddress(host, port), timeoutMs);
            return true;
        } catch (Exception e) {
            return false;
        }
    }

    private static String hmacSha256(String data, String secret) throws Exception {
        Mac mac = Mac.getInstance("HmacSHA256");
        mac.init(new SecretKeySpec(secret.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
        byte[] raw = mac.doFinal(data.getBytes(StandardCharsets.UTF_8));
        StringBuilder sb = new StringBuilder(raw.length * 2);
        for (byte b : raw) sb.append(String.format("%02x", b));
        return sb.toString();
    }

    private static void trim(ConcurrentLinkedDeque<?> deque) {
        while (deque.size() > MAX_ITEMS) deque.pollLast();
    }

    private void closeKafka() {
        consumerRunning.set(false);
        if (producer != null) {
            try { producer.close(Duration.ofSeconds(1)); } catch (Exception ignored) {}
            producer = null;
        }
        if (consumerThread != null) {
            consumerThread.interrupt();
            consumerThread = null;
        }
    }

    public void close() {
        tailer.shutdownNow();
        closeKafka();
        dispatchPool.shutdownNow();
    }
}
