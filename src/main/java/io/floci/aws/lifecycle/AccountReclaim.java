package io.floci.aws.lifecycle;

import com.github.dockerjava.api.model.Container;
import io.floci.aws.config.EmulatorConfig;
import io.floci.aws.core.common.AccountActivity;
import io.floci.aws.core.common.AccountPurgeable;
import io.floci.aws.core.common.AccountResettable;
import io.floci.aws.core.common.AwsException;
import io.floci.aws.core.common.FileTrees;
import io.floci.aws.core.common.docker.ContainerLifecycleManager;
import io.floci.aws.core.common.docker.ContainerStorageHelper;
import io.floci.aws.core.storage.StorageFactory;
import io.floci.core.lifecycle.Resettable;
import io.quarkus.arc.ClientProxy;
import io.quarkus.runtime.annotations.RegisterForReflection;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;
import org.jboss.logging.Logger;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;

/**
 * Removes one account's state and leaves every other account running. Upstream's {@code AccountPurge} closes an
 * account for good; a local account that is cleared here is used again.
 */
@ApplicationScoped
public class AccountReclaim {

    private static final Logger LOG = Logger.getLogger(AccountReclaim.class);

    private final AccountActivity activity;
    private final EmulatorConfig config;
    private final Supplier<Services> services;
    private final ContainerLifecycleManager containers;
    private final StorageFactory storage;

    /** What keeps account state outside the stores. */
    record Services(List<AccountResettable> resettable, List<AccountPurgeable> purgeable) {}

    @Inject
    AccountReclaim(AccountActivity activity, EmulatorConfig config, Instance<Resettable> resettables,
                   Instance<AccountResettable> resettable, Instance<AccountPurgeable> purgeables,
                   ContainerLifecycleManager containers, StorageFactory storage) {
        this(activity, config, () -> open(resettables, resettable, purgeables), containers, storage);
    }

    AccountReclaim(AccountActivity activity, EmulatorConfig config, Supplier<Services> services,
                   ContainerLifecycleManager containers, StorageFactory storage) {
        this.activity = activity;
        this.config = config;
        this.services = services;
        this.containers = containers;
        this.storage = storage;
    }

    /**
     * Creates every service a global reset would, so that their stores are open and lose the account's entries
     * now rather than on first use.
     */
    private static Services open(Instance<Resettable> resettables, Instance<AccountResettable> resettable,
                                 Instance<AccountPurgeable> purgeables) {
        for (Resettable service : resettables) {
            ClientProxy.unwrap(service);
        }
        List<AccountResettable> own = new ArrayList<>();
        resettable.forEach(service -> {
            ClientProxy.unwrap(service);
            own.add(service);
        });
        List<AccountPurgeable> upstream = new ArrayList<>();
        purgeables.forEach(service -> {
            if (!(service instanceof AccountResettable)) {
                upstream.add(service);
            }
        });
        return new Services(own, upstream);
    }

    Preview preview(String accountId) throws IOException {
        Path persistentRoot = Path.of(config.storage().persistentPath());
        Path codeRoot = Path.of(config.services().lambda().codePath());
        long s3Bytes = storesS3Payloads()
                ? FileTrees.regularFileBytes(persistentRoot, s3AccountPath(persistentRoot, accountId)) : 0;
        long lambdaCodeBytes = FileTrees.regularFileBytes(codeRoot, codeRoot.resolve(accountId));
        boolean busy = activity.isBusy(accountId) || isBusy(accountId, services.get()) || hasContainers(accountId);
        return new Preview(accountId, !busy, busy ? "account-busy" : null, s3Bytes, lambdaCodeBytes);
    }

    /**
     * Clears the account while nothing else can act in it, or returns false and changes nothing when it has
     * work in flight or containers.
     */
    boolean reclaim(String accountId) throws IOException {
        try (AccountActivity.Permit permit = activity.tryReclaim(accountId)) {
            if (permit == null) {
                return false;
            }
            Services current = services.get();
            if (isBusy(accountId, current) || hasContainers(accountId)) {
                return false;
            }
            Path persistentRoot = Path.of(config.storage().persistentPath());
            if (storesS3Payloads()) {
                FileTrees.checkScopedRoot(persistentRoot, s3AccountPath(persistentRoot, accountId));
            }
            Path codeRoot = Path.of(config.services().lambda().codePath());
            FileTrees.checkScopedRoot(codeRoot, codeRoot.resolve(accountId));
            clear(accountId, current);
            return true;
        }
    }

    /**
     * Clears the account for a caller that has already stopped using it. Refuses with a 409 while a service has
     * work of the account in flight. The account is fenced when no request of its own is in flight.
     */
    void reset(String accountId) {
        try (AccountActivity.Permit ignored = activity.tryReclaim(accountId)) {
            Services current = services.get();
            current.resettable().forEach(service -> service.checkAccountReset(accountId));
            clear(accountId, current);
        }
    }

    private void clear(String accountId, Services current) {
        current.resettable().forEach(service -> service.resetAccount(accountId));
        current.purgeable().forEach(service -> service.purgeAccount(accountId));
        storage.clearAccount(accountId);
        LOG.infov("Cleared account {0}", accountId);
    }

    private static boolean isBusy(String accountId, Services current) {
        for (AccountResettable service : current.resettable()) {
            try {
                service.checkAccountReset(accountId);
            } catch (AwsException refusal) {
                if (refusal.getHttpStatus() != 409) {
                    throw refusal;
                }
                return true;
            }
        }
        return false;
    }

    private boolean storesS3Payloads() {
        return !"memory".equals(config.storage().services().s3().mode().orElse(config.storage().mode()));
    }

    private static Path s3AccountPath(Path persistentRoot, String accountId) {
        return persistentRoot.resolve("s3").resolve(".accounts").resolve(accountId);
    }

    private boolean hasContainers(String accountId) {
        try {
            return !ContainerStorageHelper.CONTAINER_LABEL_ALIASES.listByLabels(
                    Map.of(ContainerStorageHelper.ACCOUNT_LABEL, accountId,
                            ContainerStorageHelper.OWNER_LABEL, ContainerStorageHelper.ownerIdentity(config)),
                    labels -> containers.getDockerClient().listContainersCmd()
                            .withShowAll(true).withLabelFilter(labels).exec(),
                    Container::getId).isEmpty();
        } catch (RuntimeException failure) {
            LOG.warnv("Could not inspect container dependencies for account {0}: {1}",
                    accountId, failure.getClass().getSimpleName());
            throw new AwsException("ServiceUnavailable", "Could not inspect account container dependencies", 503);
        }
    }

    @RegisterForReflection
    public record Preview(String accountId, boolean eligible, String blocker, long s3Bytes, long lambdaCodeBytes) {}
}
