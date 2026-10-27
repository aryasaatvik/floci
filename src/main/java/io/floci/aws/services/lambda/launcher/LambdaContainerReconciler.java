package io.floci.aws.services.lambda.launcher;

import com.github.dockerjava.api.model.Container;
import com.github.dockerjava.api.model.ContainerMount;
import io.floci.aws.config.EmulatorConfig;
import io.floci.aws.core.common.docker.ContainerLifecycleManager;
import io.floci.aws.core.common.docker.ContainerReconciler;
import io.floci.aws.core.common.docker.ContainerStorageHelper;
import io.floci.aws.services.lambda.LambdaEnvironmentLimiter;
import io.floci.core.docker.LabelAliases;
import org.jboss.logging.Logger;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

/** Reclaims this deployment's Lambda environments, which cannot survive their Runtime API server. */
final class LambdaContainerReconciler {

    static final String RUN_LABEL = "io.floci.lambda.run";
    private static final long RETRY_DELAY_SECONDS = 1;
    private static final Logger LOG = Logger.getLogger(LambdaContainerReconciler.class);
    private static final LabelAliases ALIASES = ContainerStorageHelper.CONTAINER_LABEL_ALIASES;

    private final EmulatorConfig config;
    private final ContainerReconciler containers;
    private final String owner;
    private final LambdaDockerOwnership ownership;
    /** Containers under this owner label left to the deployment that created them, so each is logged once. */
    private final Set<String> othersReported = new HashSet<>();
    private final String runId = UUID.randomUUID().toString();
    /** The place each leftover execution environment holds under the physical cap until removed. */
    private final Map<String, LambdaEnvironmentLimiter.Slot> recovered = new HashMap<>();
    private LambdaEnvironmentLimiter environmentLimiter = new LambdaEnvironmentLimiter();
    private boolean reconciled;
    private boolean retryScheduled;

    LambdaContainerReconciler(EmulatorConfig config, ContainerLifecycleManager lifecycleManager) {
        this.config = config;
        this.containers = new ContainerReconciler(lifecycleManager, LOG);
        this.owner = ContainerStorageHelper.ownerIdentity(config);
        this.ownership = new LambdaDockerOwnership(config);
    }

    Map<String, String> ownershipLabels() {
        return Map.of(ContainerStorageHelper.SERVICE_LABEL, "lambda",
                ContainerStorageHelper.OWNER_LABEL, owner,
                ContainerStorageHelper.INSTANCE_LABEL, ownership.instanceId(), RUN_LABEL, runId);
    }

    LambdaDockerOwnership ownership() {
        return ownership;
    }

    /** Counts leftovers against {@code limiter} until Docker confirms their removal. */
    synchronized void countIn(LambdaEnvironmentLimiter limiter) {
        this.environmentLimiter = limiter;
    }

    synchronized void reconcile() {
        if (reconciled || !config.services().lambda().reconcileContainersOnStartup()) {
            return;
        }
        reconciled = containers.reconcile(
                Map.of(ContainerStorageHelper.SERVICE_LABEL, "lambda", ContainerStorageHelper.OWNER_LABEL, owner),
                container -> {
                    boolean leftover = isLeftover(container);
                    if (leftover && !LambdaDockerLabels.CODE_POPULATOR.equals(
                            container.getLabels().get(ContainerStorageHelper.COMPONENT_LABEL))) {
                        recovered.computeIfAbsent(container.getId(), _ -> environmentLimiter.reserveRecovered());
                    }
                    return leftover;
                },
                container -> {
                    LambdaEnvironmentLimiter.Slot slot = recovered.remove(container.getId());
                    if (slot != null) {
                        slot.close();
                    }
                });
        if (reconciled) {
            // A leftover a later listing no longer returns was removed by someone else.
            recovered.values().forEach(LambdaEnvironmentLimiter.Slot::close);
            recovered.clear();
        } else if (!recovered.isEmpty() && !retryScheduled) {
            // Leftovers can fill the cap, so no cold start would come along to retry their removal.
            retryScheduled = true;
            CompletableFuture.delayedExecutor(RETRY_DELAY_SECONDS, TimeUnit.SECONDS,
                    task -> Thread.ofVirtual().name("lambda-leftover-removal").start(task))
                    .execute(this::retry);
        }
    }

    private synchronized void retry() {
        retryScheduled = false;
        reconcile();
    }

    private boolean isLeftover(Container container) {
        String previousRun = ALIASES.labelValue(container.getLabels(), RUN_LABEL);
        boolean stale = previousRun != null && !previousRun.isBlank()
                ? !runId.equals(previousRun)
                // Environments named by their function but carrying no run label come from a
                // Floci that predates the run label; this process always stamps both.
                : container.getLabels().containsKey(LambdaDockerLabels.FUNCTION);
        if (!stale || ownership.created(container.getLabels(), mountedVolumes(container))) {
            return stale;
        }
        if (othersReported.add(container.getId())) {
            LOG.infov("Leaving Lambda container {0}: it has this owner label, but this data directory "
                    + "did not create it", container.getId());
        }
        return false;
    }

    private static Stream<String> mountedVolumes(Container container) {
        List<ContainerMount> mounts = container.getMounts();
        return mounts == null ? Stream.empty() : mounts.stream().map(ContainerMount::getName);
    }
}
