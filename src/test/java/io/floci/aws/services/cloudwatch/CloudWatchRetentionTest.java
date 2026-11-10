package io.floci.aws.services.cloudwatch;

import io.floci.aws.config.EmulatorConfig;
import io.floci.aws.core.common.RegionResolver;
import io.floci.aws.core.common.ServiceConfigAccess;
import io.floci.aws.core.storage.StorageFactory;
import io.floci.aws.core.storage.WriteProfile;
import io.floci.aws.services.cloudwatch.logs.CloudWatchLogsService;
import io.floci.aws.services.cloudwatch.logs.model.LogEvent;
import io.floci.aws.services.cloudwatch.metrics.CloudWatchMetricsService;
import io.floci.aws.services.cloudwatch.metrics.model.MetricDatum;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.core.type.TypeReference;

import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.*;

class CloudWatchRetentionTest {

    private static final String ACCOUNT = "111111111111";
    private static final String OTHER = "222222222222";
    private static final String REGION = "us-east-1";

    @TempDir Path directory;

    @Test
    void sweepDropsOldHistoryInEveryAccountAndLeavesTheIndexesUsable() {
        EmulatorConfig config = config(600, 86_400);
        ServiceConfigAccess access = mock(ServiceConfigAccess.class);
        when(access.storageMode(anyString())).thenReturn("persistent");
        when(access.storageFlushInterval(anyString())).thenReturn(3_600_000L);
        StorageFactory factory = new StorageFactory(config, access);
        try {
            RegionResolver region = new RegionResolver(REGION, ACCOUNT);
            CloudWatchMetricsService metrics = new CloudWatchMetricsService(factory, region);
            CloudWatchLogsService logs = new CloudWatchLogsService(factory, config, region, null, null);
            metrics.buildMetricKeyIndex();
            Instant now = Instant.now();
            for (String account : List.of(ACCOUNT, OTHER)) {
                metrics.putMetricDataForAccount(account, "custom", List.of(
                        datum(now.minusSeconds(601)), datum(now.minusSeconds(600))), REGION);
                logs.createLogGroupForAccount(account, "/ttl", null, null, REGION);
                logs.createLogStreamForAccount(account, "/ttl", "s", REGION);
                logs.putLogEventsForAccount(account, "/ttl", "s", List.of(
                        event("old", now.minusSeconds(86_401)), event("boundary", now.minusSeconds(86_400))), REGION);
            }
            CloudWatchRetention retention = new CloudWatchRetention(metrics, logs, config);

            retention.sweep(now);

            assertEquals(2, factory.create("cloudwatchmetrics", "cwmetrics.json",
                    new TypeReference<Map<String, MetricDatum>>() {}, WriteProfile.APPEND_HEAVY).scanAllAccounts().size());
            assertEquals(List.of("boundary", "boundary"), factory.create("cloudwatchlogs", "cwlogs-events.json",
                    new TypeReference<Map<String, LogEvent>>() {}, WriteProfile.APPEND_HEAVY).scanAllAccounts().stream()
                    .map(LogEvent::getMessage).toList());
            // The swept indexes keep working: the next sweep drops what was the boundary.
            retention.sweep(now.plusSeconds(1));
            assertEquals(0, factory.create("cloudwatchmetrics", "cwmetrics.json",
                    new TypeReference<Map<String, MetricDatum>>() {}, WriteProfile.APPEND_HEAVY).scanAllAccounts().size());
            assertEquals(0, factory.create("cloudwatchlogs", "cwlogs-events.json",
                    new TypeReference<Map<String, LogEvent>>() {}, WriteProfile.APPEND_HEAVY).scanAllAccounts().size());
            logs.putLogEvents("/ttl", "s", List.of(event("fresh", now)), REGION);
            assertEquals(List.of("fresh"), logs.getLogEvents("/ttl", "s", null, null, 100, true, null, REGION)
                    .events().stream().map(LogEvent::getMessage).toList());
        } finally {
            factory.shutdownAll();
        }
    }

    @Test
    void disabledCeilingsSweepNothingAndScheduleNothing() {
        CloudWatchMetricsService metrics = mock(CloudWatchMetricsService.class);
        CloudWatchLogsService logs = mock(CloudWatchLogsService.class);
        CloudWatchRetention retention = new CloudWatchRetention(metrics, logs, config(0, 0));

        retention.onStartup();
        retention.sweep(Instant.now());
        retention.onShutdown();

        verifyNoInteractions(metrics, logs);
    }

    @Test
    void aNegativeCeilingIsRefused() {
        assertThrows(IllegalArgumentException.class, () -> new CloudWatchRetention(
                mock(CloudWatchMetricsService.class), mock(CloudWatchLogsService.class), config(-1, 0)));
    }

    private static MetricDatum datum(Instant at) {
        return MetricDatum.of("value", "Count", 1, List.of(), at.getEpochSecond());
    }

    private static Map<String, Object> event(String message, Instant at) {
        return Map.of("message", message, "timestamp", at.toEpochMilli());
    }

    private EmulatorConfig config(long metricSeconds, long logSeconds) {
        EmulatorConfig config = mock(EmulatorConfig.class, RETURNS_DEEP_STUBS);
        when(config.defaultAccountId()).thenReturn(ACCOUNT);
        when(config.storage().persistentPath()).thenReturn(directory.toString());
        when(config.storage().wal().compactionIntervalMs()).thenReturn(3_600_000L);
        when(config.services().cloudwatchlogs().maxEventsPerQuery()).thenReturn(10_000);
        when(config.services().cloudwatchlogs().maxStoredEvents()).thenReturn(20_000);
        when(config.services().cloudwatchlogs().retentionSeconds()).thenReturn(logSeconds);
        when(config.services().cloudwatchmetrics().retentionSeconds()).thenReturn(metricSeconds);
        return config;
    }
}
