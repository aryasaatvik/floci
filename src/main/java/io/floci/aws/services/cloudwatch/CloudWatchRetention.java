package io.floci.aws.services.cloudwatch;

import io.floci.aws.config.EmulatorConfig;
import io.floci.aws.lifecycle.ShutdownHook;
import io.floci.aws.lifecycle.ShutdownOrder;
import io.floci.aws.lifecycle.StartupHook;
import io.floci.aws.lifecycle.StartupOrder;
import io.floci.aws.services.cloudwatch.logs.CloudWatchLogsService;
import io.floci.aws.services.cloudwatch.metrics.CloudWatchMetricsService;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.jboss.logging.Logger;

import java.time.Instant;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Optional age ceilings on metric datapoints and log events, swept at startup and once a minute.
 * AWS keeps both for far longer than a local emulator has room for; upstream bounds their count,
 * not their age. Log group retention policies and alarm history are unaffected.
 */
@ApplicationScoped
public class CloudWatchRetention implements StartupHook, ShutdownHook {

    private static final Logger LOG = Logger.getLogger(CloudWatchRetention.class);
    private static final long SWEEP_INTERVAL_SECONDS = 60;

    private final CloudWatchMetricsService metrics;
    private final CloudWatchLogsService logs;
    private final long metricSeconds;
    private final long logSeconds;
    private ScheduledExecutorService scheduler;

    @Inject
    public CloudWatchRetention(CloudWatchMetricsService metrics, CloudWatchLogsService logs, EmulatorConfig config) {
        this.metrics = metrics;
        this.logs = logs;
        this.metricSeconds = config.services().cloudwatchmetrics().retentionSeconds();
        this.logSeconds = config.services().cloudwatchlogs().retentionSeconds();
        if (metricSeconds < 0 || logSeconds < 0) {
            throw new IllegalArgumentException("floci.services.cloudwatchmetrics.retention-seconds and "
                    + "floci.services.cloudwatchlogs.retention-seconds must not be negative");
        }
    }

    @Override
    public String startupHookName() {
        return "CloudWatch age ceilings";
    }

    @Override
    public int startupOrder() {
        return StartupOrder.STATE_RECOVERY + 80;
    }

    @Override
    public void onStartup() {
        if (metricSeconds == 0 && logSeconds == 0) {
            return;
        }
        sweepSafely();
        scheduler = Executors.newSingleThreadScheduledExecutor(
                Thread.ofPlatform().daemon().name("cloudwatch-retention").factory());
        scheduler.scheduleWithFixedDelay(this::sweepSafely, SWEEP_INTERVAL_SECONDS, SWEEP_INTERVAL_SECONDS,
                TimeUnit.SECONDS);
    }

    private void sweepSafely() {
        try {
            sweep(Instant.now());
        } catch (RuntimeException e) {
            LOG.errorv(e, "CloudWatch retention sweep failed; the next one retries");
        }
    }

    void sweep(Instant now) {
        if (metricSeconds > 0) {
            metrics.deleteMetricDataBefore(now.minusSeconds(metricSeconds));
        }
        if (logSeconds > 0) {
            logs.deleteEventsBefore(now.minusSeconds(logSeconds).toEpochMilli());
        }
    }

    @Override
    public String shutdownHookName() {
        return "CloudWatch age ceilings";
    }

    @Override
    public int shutdownOrder() {
        return ShutdownOrder.STREAM_CONSUMERS + 30;
    }

    /** Stops the sweeps ahead of the storage flush, letting one under way finish. */
    @Override
    public void onShutdown() {
        if (scheduler == null) {
            return;
        }
        scheduler.shutdown();
        try {
            if (!scheduler.awaitTermination(5, TimeUnit.SECONDS)) {
                scheduler.shutdownNow();
            }
        } catch (InterruptedException e) {
            scheduler.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }
}
