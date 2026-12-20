package com.voltpay.config;

public record AppConfig(
        String voltHost,
        int voltPort,
        String voltHosts,
        int httpPort,
        boolean forceDemo,
        int partitionCount,
        int ttlSeconds,
        String kafkaBootstrap,
        String kafkaTopic,
        String webhookSecret
) {
    public static AppConfig fromEnv() {
        String host = env("VOLTDB_HOST", "127.0.0.1");
        int port = envInt("VOLTDB_PORT", 21212);
        int httpPort = envInt("APP_PORT", 8090);
        String hosts = env("VOLTDB_HOSTS", host + ":" + port);
        return new AppConfig(
                host,
                port,
                hosts,
                httpPort,
                Boolean.parseBoolean(env("DEMO_MODE", "false")),
                envInt("VOLTDB_PARTITIONS", 4),
                envInt("VOLTDB_TTL_SECONDS", 120),
                env("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092"),
                env("KAFKA_TOPIC", "voltpay.fraud.events"),
                env("WEBHOOK_SECRET", java.util.UUID.randomUUID().toString())
        );
    }

    private static String env(String key, String fallback) {
        String val = System.getenv(key);
        return (val == null || val.isBlank()) ? fallback : val.trim();
    }

    private static int envInt(String key, int fallback) {
        String val = System.getenv(key);
        if (val == null || val.isBlank()) return fallback;
        try {
            return Integer.parseInt(val.trim());
        } catch (NumberFormatException ignored) {
            return fallback;
        }
    }
}
