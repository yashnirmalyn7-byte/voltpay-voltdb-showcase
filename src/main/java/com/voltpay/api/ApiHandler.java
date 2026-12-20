package com.voltpay.api;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.voltpay.model.Models.*;
import com.voltpay.service.HybridPaymentEngine;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.LinkedHashMap;
import java.util.Map;

public class ApiHandler implements HttpHandler {

    private final HybridPaymentEngine engine;
    private final ObjectMapper mapper = new ObjectMapper();

    private static final Map<String, String> MIME_TYPES = Map.of(
            "html", "text/html; charset=utf-8",
            "css",  "text/css; charset=utf-8",
            "js",   "application/javascript; charset=utf-8",
            "json", "application/json; charset=utf-8",
            "svg",  "image/svg+xml",
            "png",  "image/png",
            "ico",  "image/x-icon"
    );

    public ApiHandler(HybridPaymentEngine engine) {
        this.engine = engine;
    }

    @Override
    public void handle(HttpExchange ex) throws IOException {
        String path = ex.getRequestURI().getPath();
        String method = ex.getRequestMethod().toUpperCase();

        ex.getResponseHeaders().set("Access-Control-Allow-Origin", "*");
        ex.getResponseHeaders().set("Access-Control-Allow-Methods", "GET, POST, PUT, OPTIONS");
        ex.getResponseHeaders().set("Access-Control-Allow-Headers", "Content-Type, X-VoltPay-Signature, X-VoltPay-Event");

        if ("OPTIONS".equals(method)) {
            ex.sendResponseHeaders(204, -1);
            ex.close();
            return;
        }

        try {
            if (path.startsWith("/api/")) {
                handleApi(ex, path, method);
            } else {
                handleStatic(ex, path);
            }
        } catch (IllegalArgumentException e) {
            sendJson(ex, 400, Map.of("error", e.getMessage() == null ? "Invalid request" : e.getMessage()));
        } catch (Exception e) {
            sendJson(ex, 500, Map.of("error", e.getMessage() == null ? "Internal server error" : e.getMessage()));
        }
    }

    private void handleApi(HttpExchange ex, String path, String method) throws IOException {
        switch (path) {
            case "/api/status" -> {
                if ("GET".equals(method)) sendJson(ex, 200, engine.getStatus());
                else sendMethodNotAllowed(ex);
            }
            case "/api/cluster" -> {
                if ("GET".equals(method)) sendJson(ex, 200, engine.getClusterStatus());
                else sendMethodNotAllowed(ex);
            }
            case "/api/overview" -> {
                if ("GET".equals(method)) sendJson(ex, 200, engine.getOverview());
                else sendMethodNotAllowed(ex);
            }
            case "/api/payments" -> {
                if ("POST".equals(method)) {
                    PaymentRequest req = readJson(ex, PaymentRequest.class);
                    sendJson(ex, 200, engine.processPayment(req));
                } else sendMethodNotAllowed(ex);
            }
            case "/api/transfers" -> {
                if ("POST".equals(method)) {
                    TransferRequest req = readJson(ex, TransferRequest.class);
                    sendJson(ex, 200, engine.transferFunds(req));
                } else sendMethodNotAllowed(ex);
            }
            case "/api/accounts/reset" -> {
                if ("POST".equals(method)) {
                    TopUpRequest req = readJson(ex, TopUpRequest.class);
                    sendJson(ex, 200, engine.resetBalance(req));
                } else sendMethodNotAllowed(ex);
            }
            case "/api/benchmark" -> {
                if ("POST".equals(method)) {
                    BenchmarkRequest req = readJson(ex, BenchmarkRequest.class);
                    sendJson(ex, 200, engine.runBenchmark(req));
                } else sendMethodNotAllowed(ex);
            }
            case "/api/benchmarks/history" -> {
                if ("GET".equals(method)) sendJson(ex, 200, engine.getBenchmarkHistory());
                else sendMethodNotAllowed(ex);
            }
            case "/api/sql" -> {
                if ("POST".equals(method)) {
                    SqlQueryRequest req = readJson(ex, SqlQueryRequest.class);
                    sendJson(ex, 200, engine.runSqlQuery(req));
                } else sendMethodNotAllowed(ex);
            }
            case "/api/streams" -> {
                if ("GET".equals(method)) sendJson(ex, 200, engine.streams().getStatus());
                else sendMethodNotAllowed(ex);
            }
            case "/api/streams/kafka/connect" -> {
                if ("POST".equals(method)) {
                    engine.streams().tryConnectKafka(true);
                    sendJson(ex, 200, engine.streams().getStatus());
                } else sendMethodNotAllowed(ex);
            }
            case "/api/streams/webhook/config" -> {
                if ("POST".equals(method) || "PUT".equals(method)) {
                    WebhookConfigRequest req = readJson(ex, WebhookConfigRequest.class);
                    engine.streams().updateWebhookConfig(req);
                    sendJson(ex, 200, engine.streams().getStatus());
                } else sendMethodNotAllowed(ex);
            }
            case "/api/streams/test" -> {
                if ("POST".equals(method)) {
                    engine.streams().sendTestEvent();
                    sendJson(ex, 200, Map.of("ok", true));
                } else sendMethodNotAllowed(ex);
            }
            case "/api/webhook/sink" -> {
                if ("POST".equals(method)) {
                    String body;
                    try (InputStream is = ex.getRequestBody()) {
                        body = new String(is.readAllBytes(), StandardCharsets.UTF_8);
                    }
                    String sig = ex.getRequestHeaders().getFirst("X-VoltPay-Signature");
                    engine.streams().recordWebhookInbox(sig, body);
                    sendJson(ex, 200, Map.of("received", true));
                } else sendMethodNotAllowed(ex);
            }
            case "/api/mode/connect-voltdb" -> {
                if ("POST".equals(method)) sendJson(ex, 200, engine.tryConnectVoltDb(true));
                else sendMethodNotAllowed(ex);
            }
            case "/api/mode/demo" -> {
                if ("POST".equals(method)) sendJson(ex, 200, engine.switchToDemo());
                else sendMethodNotAllowed(ex);
            }
            case "/api/artifacts" -> {
                if ("GET".equals(method)) sendJson(ex, 200, loadShowcaseArtifacts());
                else sendMethodNotAllowed(ex);
            }
            default -> {
                if (path.startsWith("/api/accounts/") && "GET".equals(method)) {
                    String idStr = path.substring("/api/accounts/".length());
                    long accountId = Long.parseLong(idStr);
                    sendJson(ex, 200, engine.getAccountSnapshot(accountId));
                } else if (path.startsWith("/api/rules/") && ("PUT".equals(method) || "POST".equals(method))) {
                    String ruleId = URLDecoder.decode(path.substring("/api/rules/".length()), StandardCharsets.UTF_8);
                    RuleUpdateRequest req = readJson(ex, RuleUpdateRequest.class);
                    sendJson(ex, 200, engine.updateRule(ruleId, req));
                } else {
                    sendJson(ex, 404, Map.of("error", "Not found: " + path));
                }
            }
        }
    }

    private Map<String, String> loadShowcaseArtifacts() {
        Map<String, String> out = new LinkedHashMap<>();
        out.put("schema.sql", readFileSafe("voltdb/schema.sql"));
        out.put("deployment.xml", readFileSafe("voltdb/deployment.xml"));
        out.put("deployment-ha.xml", readFileSafe("voltdb/deployment-ha.xml"));
        out.put("ProcessPayment.java", readFileSafe("voltdb/procedures/src/main/java/com/voltpay/procs/ProcessPayment.java"));
        out.put("TransferFunds.java", readFileSafe("voltdb/procedures/src/main/java/com/voltpay/procs/TransferFunds.java"));
        out.put("docker-compose.yml", readFileSafe("docker-compose.yml"));
        out.put("docker-compose.ha.yml", readFileSafe("docker-compose.ha.yml"));
        out.put("docker-compose.kafka.yml", readFileSafe("docker-compose.kafka.yml"));
        return out;
    }

    private String readFileSafe(String relative) {
        try {
            Path p = Paths.get(relative);
            if (Files.isRegularFile(p)) {
                return Files.readString(p, StandardCharsets.UTF_8);
            }
        } catch (IOException ignored) {}
        return "// File not found in working directory: " + relative;
    }

    private void handleStatic(HttpExchange ex, String path) throws IOException {
        String cleanPath = path.equals("/") ? "/index.html" : path;
        if (cleanPath.contains("..")) {
            sendJson(ex, 403, Map.of("error", "Forbidden"));
            return;
        }
        String resource = "web" + cleanPath;
        try (InputStream is = ApiHandler.class.getClassLoader().getResourceAsStream(resource)) {
            if (is == null) {
                sendJson(ex, 404, Map.of("error", "Asset not found: " + cleanPath));
                return;
            }
            byte[] bytes = is.readAllBytes();
            String ext = "";
            int dot = cleanPath.lastIndexOf('.');
            if (dot >= 0) ext = cleanPath.substring(dot + 1).toLowerCase();
            ex.getResponseHeaders().set("Content-Type", MIME_TYPES.getOrDefault(ext, "application/octet-stream"));
            ex.getResponseHeaders().set("Cache-Control", "no-store");
            ex.sendResponseHeaders(200, bytes.length);
            try (OutputStream os = ex.getResponseBody()) {
                os.write(bytes);
            }
        }
    }

    private <T> T readJson(HttpExchange ex, Class<T> clazz) throws IOException {
        try (InputStream is = ex.getRequestBody()) {
            return mapper.readValue(is, clazz);
        }
    }

    private void sendJson(HttpExchange ex, int status, Object body) throws IOException {
        byte[] bytes = mapper.writeValueAsBytes(body);
        ex.getResponseHeaders().set("Content-Type", "application/json; charset=utf-8");
        ex.getResponseHeaders().set("Cache-Control", "no-store");
        ex.sendResponseHeaders(status, bytes.length);
        try (OutputStream os = ex.getResponseBody()) {
            os.write(bytes);
        }
    }

    private void sendMethodNotAllowed(HttpExchange ex) throws IOException {
        sendJson(ex, 405, Map.of("error", "Method not allowed"));
    }
}
