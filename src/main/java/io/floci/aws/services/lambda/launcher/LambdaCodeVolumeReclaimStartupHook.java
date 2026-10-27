package io.floci.aws.services.lambda.launcher;

import io.floci.aws.config.EmulatorConfig;
import io.floci.aws.lifecycle.StartupHook;
import io.floci.aws.lifecycle.StartupOrder;
import io.floci.aws.services.lambda.LambdaFunctionStore;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;
import org.jboss.logging.Logger;

/**
 * Reclaims the code volumes an earlier Floci process left behind, once the functions that may still
 * mount them are loaded. Leftover environments are removed first, as they hold their volumes.
 */
@ApplicationScoped
public class LambdaCodeVolumeReclaimStartupHook implements StartupHook {

    private static final Logger LOG = Logger.getLogger(LambdaCodeVolumeReclaimStartupHook.class);

    private final EmulatorConfig config;
    private final Instance<ContainerLauncher> launcher;
    private final Instance<LambdaFunctionStore> functions;

    @Inject
    public LambdaCodeVolumeReclaimStartupHook(EmulatorConfig config, Instance<ContainerLauncher> launcher,
                                              Instance<LambdaFunctionStore> functions) {
        this.config = config;
        this.launcher = launcher;
        this.functions = functions;
    }

    @Override
    public String startupHookName() {
        return "Lambda code volume reclaim";
    }

    @Override
    public int startupOrder() {
        return StartupOrder.STATE_RECOVERY + 70;
    }

    @Override
    public void onStartup() {
        if (!config.services().lambda().enabled()
                || !config.services().lambda().reconcileContainersOnStartup()
                || !LambdaRuntimeLauncherProducer.requireValidExecutor(config).equals("docker")) {
            return;
        }
        try {
            ContainerLauncher docker = launcher.get();
            docker.removeLeftoverContainers();
            docker.removeUnusedCodeVolumes(functions.get().listAll());
        } catch (RuntimeException e) {
            LOG.warnv("Could not reclaim unused Lambda code volumes: {0}", e.getMessage());
        }
    }
}
