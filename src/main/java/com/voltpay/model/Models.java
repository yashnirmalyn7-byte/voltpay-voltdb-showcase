package com.voltpay.model;

import java.util.List;
import java.util.Map;

public final class Models {

    private Models() {}

    public record EngineStatus(
            String mode,                 // "VOLTDB_LIVE" or "DEMO_SIMULATOR"
            boolean connected,
            String voltHost,
            int voltPort,
            int partitionCount,
            int ttlSeconds,
            String statusMessage,
            long uptimeSeconds,
            String voltVersion,
            String voltEdition
    ) {}

    public record AccountView(
            long accountId,
            String holderName,
            String email,
            String tier,
            String homeCountry,
            long balanceCents,
            long dailyLimitCents,
            String status,
            int partitionId
    ) {}

    public record CategoryView(
            String categoryCode,
            String displayName,
            boolean highRisk,
            int riskScoreBase
    ) {}

    public record FraudRuleView(
            String ruleId,
            String ruleName,
            String description,
            long thresholdValue,
            String action,
            boolean enabled
    ) {}

    public record TransactionView(
            String txId,
            long accountId,
            Long counterpartyId,
            String merchantName,
            String categoryCode,
            String countryCode,
            long amountCents,
            String txType,
            String decision,
            int riskScore,
            String triggeredRules,
            long latencyMicros,
            long createdAtMs,
            int partitionId
    ) {}

    public record FraudAlertView(
            String alertId,
            long accountId,
            String txId,
            String severity,
            String ruleId,
            String reason,
            long amountCents,
            String status,
            long createdAtMs
    ) {}

    public record ExportEventView(
            String eventId,
            long accountId,
            String txId,
            String decision,
            int riskScore,
            long amountCents,
            String countryCode,
            String merchantName,
            String triggeredRules,
            long eventTsMs,
            String csvLine
    ) {}

    public record VelocityRowView(
            String eventId,
            long accountId,
            long amountCents,
            String countryCode,
            long eventTsMs,
            long expiresInSeconds,
            int partitionId
    ) {}

    public record CategoryStatView(
            String categoryCode,
            String decision,
            long txCount,
            long totalAmountCents
    ) {}

    public record AlertStatView(
            String severity,
            String ruleId,
            long alertCount,
            long totalAmountCents
    ) {}

    public record PartitionStatView(
            int partitionId,
            long txCount,
            long approvedCount,
            long flaggedCount,
            long blockedCount,
            long accountCount,
            long ttlRowCount
    ) {}

    public record PaymentRequest(
            long accountId,
            String merchantName,
            String categoryCode,
            String countryCode,
            long amountCents
    ) {}

    public record PaymentResult(
            String txId,
            long accountId,
            String decision,
            int riskScore,
            String triggeredRules,
            long newBalanceCents,
            long windowTxCount,
            long windowSumCents,
            String reason,
            boolean exported,
            int partitionId,
            long latencyMicros,
            String procedureType
    ) {}

    public record TransferRequest(
            long fromAccountId,
            long toAccountId,
            long amountCents
    ) {}

    public record TransferResult(
            String txId,
            long fromAccountId,
            long toAccountId,
            long fromNewBalanceCents,
            long toNewBalanceCents,
            long amountCents,
            int fromPartition,
            int toPartition,
            boolean crossPartition,
            long latencyMicros,
            String procedureType
    ) {}

    public record RuleUpdateRequest(
            boolean enabled,
            long thresholdValue
    ) {}

    public record TopUpRequest(
            long accountId,
            long balanceCents
    ) {}

    public record BenchmarkRequest(
            int count,
            int concurrency,
            boolean includeFraudMix,
            Integer fraudPercent,
            Integer transferPercent,
            Integer targetTps
    ) {
        public int effectiveFraudPercent() {
            if (fraudPercent != null) return Math.min(100, Math.max(0, fraudPercent));
            return includeFraudMix ? 30 : 0;
        }
        public int effectiveTransferPercent() {
            if (transferPercent != null) return Math.min(100, Math.max(0, transferPercent));
            return 0;
        }
        public int effectiveTargetTps() {
            if (targetTps != null) return Math.max(0, targetTps);
            return 0;
        }
    }

    public record ThroughputPoint(
            int bucketIndex,
            long elapsedMs,
            double tps,
            int count,
            double avgLatencyMs
    ) {}

    public record BenchmarkResult(
            String runId,
            long timestampMs,
            String mode,
            int totalRequests,
            int concurrency,
            int fraudPercent,
            int transferPercent,
            int succeeded,
            int failed,
            int approved,
            int flagged,
            int blocked,
            int declined,
            int transfers,
            long elapsedMs,
            double tps,
            double avgLatencyMs,
            double p50LatencyMs,
            double p75LatencyMs,
            double p90LatencyMs,
            double p95LatencyMs,
            double p99LatencyMs,
            double maxLatencyMs,
            Map<Integer, Long> partitionDistribution,
            List<ThroughputPoint> throughputSeries
    ) {}

    public record ClusterNodeView(
            int hostId,
            String hostname,
            String ipAddress,
            int clientPort,
            String version,
            String edition,
            int siteCount,
            String status
    ) {}

    public record ClusterStatusPayload(
            String mode,
            String version,
            String edition,
            int hostCount,
            int kfactor,
            int sitesPerHost,
            int totalPartitions,
            String haSummary,
            List<ClusterNodeView> nodes
    ) {}

    public record WebhookConfigRequest(String url, boolean enabled) {}

    public record WebhookDeliveryView(
            String deliveryId,
            String targetUrl,
            int httpStatus,
            boolean ok,
            long latencyMs,
            long timestampMs,
            String payload,
            String error
    ) {}

    public record WebhookInboxItem(
            String inboxId,
            long receivedAtMs,
            boolean signatureValid,
            String signatureHeader,
            String body
    ) {}

    public record KafkaMessageView(
            String topic,
            int partition,
            long offset,
            String key,
            String value,
            long timestampMs,
            String source
    ) {}

    public record StreamStatusPayload(
            String kafkaMode,
            boolean kafkaLive,
            String kafkaBootstrap,
            String kafkaTopic,
            String kafkaStatusMessage,
            long kafkaProduced,
            long kafkaConsumed,
            boolean webhookEnabled,
            String webhookUrl,
            long webhookSent,
            long webhookDelivered,
            long webhookFailed,
            double webhookAvgLatencyMs,
            long csvExportLinesIngested,
            List<KafkaMessageView> kafkaMessages,
            List<WebhookDeliveryView> webhookDeliveries,
            List<WebhookInboxItem> webhookInbox
    ) {}

    public record AccountSnapshot(
            AccountView account,
            Map<String, Long> decisionCounts,
            Map<String, Long> decisionVolumes,
            long windowTxCount,
            long windowSumCents,
            List<TransactionView> recentTransactions
    ) {}

    public record SqlQueryRequest(String sql) {}

    public record SqlQueryResult(
            boolean ok,
            String mode,
            List<String> columns,
            List<List<Object>> rows,
            long elapsedMicros,
            String error
    ) {}

    public record OverviewPayload(
            EngineStatus status,
            long totalTransactions,
            long approvedCount,
            long flaggedCount,
            long blockedCount,
            long declinedCount,
            long totalVolumeCents,
            long activeTtlRows,
            long exportedCount,
            double avgLatencyMicros,
            List<AccountView> accounts,
            List<CategoryView> categories,
            List<FraudRuleView> rules,
            List<CategoryStatView> categoryStats,
            List<AlertStatView> alertStats,
            List<PartitionStatView> partitionStats,
            List<TransactionView> recentTransactions,
            List<FraudAlertView> recentAlerts,
            List<ExportEventView> exportEvents,
            List<VelocityRowView> ttlSampleRows
    ) {}
}
