package io.floci.aws.services.lambda.launcher;

import io.floci.aws.config.EmulatorConfig;
import io.floci.aws.core.common.docker.ContainerStorageHelper;
import org.jboss.logging.Logger;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.stream.Stream;

/**
 * Which Lambda containers and code volumes on the Docker daemon this data directory created. The owner label is
 * only the resource namespace and API port, which a second Floci on the same daemon can share, so a startup
 * reclaim trusting it alone would take the other's live resources for leftovers.
 */
final class LambdaDockerOwnership {

    /** Holds a marker, named after the volume, for each code volume this data directory populated. */
    static final String CODE_VOLUME_MARKER_DIR = "lambda-codevol-markers";
    private static final String INSTANCE_FILE = "lambda-instance-id";
    private static final Logger LOG = Logger.getLogger(LambdaDockerOwnership.class);

    private final EmulatorConfig config;
    private String instanceId;

    LambdaDockerOwnership(EmulatorConfig config) {
        this.config = config;
    }

    /** Kept in the data directory, so it survives a restart and differs between deployments. */
    synchronized String instanceId() {
        if (instanceId == null) {
            instanceId = readOrCreateInstanceId();
        }
        return instanceId;
    }

    /**
     * Whether this data directory created the resource carrying {@code labels}. A resource from before the
     * instance label is this deployment's only if it populated one of {@code codeVolumes}, the code volume the
     * resource is or mounts.
     */
    boolean created(Map<String, String> labels, Stream<String> codeVolumes) {
        String stamp = labels.get(ContainerStorageHelper.INSTANCE_LABEL);
        if (stamp != null) {
            return stamp.equals(instanceId());
        }
        Path markers = Path.of(config.storage().persistentPath(), CODE_VOLUME_MARKER_DIR);
        return codeVolumes.filter(Objects::nonNull)
                .anyMatch(name -> Files.isRegularFile(markers.resolve(name), LinkOption.NOFOLLOW_LINKS));
    }

    private String readOrCreateInstanceId() {
        Path file = Path.of(config.storage().persistentPath(), INSTANCE_FILE);
        try {
            if (Files.isRegularFile(file)) {
                String persisted = Files.readString(file).strip();
                if (!persisted.isEmpty()) {
                    return persisted;
                }
            }
            Files.createDirectories(file.getParent());
            Path temp = Files.createTempFile(file.getParent(), INSTANCE_FILE, ".tmp");
            String created = UUID.randomUUID().toString();
            Files.writeString(temp, created);
            Files.move(temp, file, StandardCopyOption.ATOMIC_MOVE);
            return created;
        } catch (IOException e) {
            LOG.warnv("Could not persist the Lambda instance id at {0}, so a restart will not reclaim this "
                    + "run''s Docker resources: {1}", file, e.getMessage());
            return UUID.randomUUID().toString();
        }
    }
}
