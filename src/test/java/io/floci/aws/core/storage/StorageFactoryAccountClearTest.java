package io.floci.aws.core.storage;

import io.floci.aws.config.EmulatorConfig;
import io.floci.aws.core.common.ServiceConfigAccess;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import tools.jackson.core.type.TypeReference;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class StorageFactoryAccountClearTest {

    private static final String ACCOUNT = "111111111111";
    private static final String OTHER = "222222222222";

    @TempDir Path directory;

    @ParameterizedTest
    @ValueSource(strings = {"persistent", "hybrid", "wal"})
    void clearReachesOpenAndUnopenedStoresOnceAndTheAccountStaysUsable(String mode) throws IOException {
        List<String> names = List.of("open.json", "journal.json", "cold.json");
        StorageFactory first = factory(mode);
        for (String name : names) {
            store(first, name).putForAccount(ACCOUNT, "key", "old-" + name);
            store(first, name).putForAccount(OTHER, "key", "kept-" + name);
        }
        first.shutdownAll();

        StorageFactory second = factory(mode);
        AccountAwareStorageBackend<String> open = store(second, "open.json");
        AccountAwareStorageBackend<String> journal = store(second, "journal.json");
        second.clearAccount(ACCOUNT);

        for (AccountAwareStorageBackend<String> cleared : List.of(open, journal)) {
            assertEquals(Optional.empty(), cleared.getForAccount(ACCOUNT, "key"));
        }
        assertFalse(onDisk("open").contains("old-open.json"), "a snapshot or journal kept a cleared value");
        assertFalse(onDisk("journal").contains("old-journal.json"), "a snapshot or journal kept a cleared value");
        open.putForAccount(ACCOUNT, "key", "new-open");
        second.shutdownAll();

        StorageFactory third = factory(mode);
        AccountAwareStorageBackend<String> cold = store(third, "cold.json");
        assertEquals(Optional.empty(), cold.getForAccount(ACCOUNT, "key"));
        assertEquals(Optional.of("kept-cold.json"), cold.getForAccount(OTHER, "key"));
        assertEquals(Optional.of("new-open"), store(third, "open.json").getForAccount(ACCOUNT, "key"));
        cold.putForAccount(ACCOUNT, "key", "new-cold");
        third.shutdownAll();

        StorageFactory fourth = factory(mode);
        assertEquals(Optional.of("new-cold"), store(fourth, "cold.json").getForAccount(ACCOUNT, "key"),
                "a store is cleared once, not at every start");
        fourth.clearAccount(ACCOUNT);
        assertEquals(Optional.empty(), store(fourth, "cold.json").getForAccount(ACCOUNT, "key"));
        assertEquals(Optional.empty(), store(fourth, "open.json").getForAccount(ACCOUNT, "key"),
                "a later clear also reaches a store that is not open");
        assertEquals(Optional.of("kept-open.json"), store(fourth, "open.json").getForAccount(OTHER, "key"));
        fourth.shutdownAll();
    }

    private static AccountAwareStorageBackend<String> store(StorageFactory factory, String name) {
        return factory.create("sqs", name, new TypeReference<Map<String, String>>() {},
                "journal.json".equals(name) ? WriteProfile.APPEND_HEAVY : WriteProfile.DEFAULT);
    }

    /** Every file of one store, snapshot and journal alike. */
    private String onDisk(String store) throws IOException {
        try (Stream<Path> files = Files.walk(directory)) {
            StringBuilder contents = new StringBuilder();
            for (Path file : files.filter(Files::isRegularFile)
                    .filter(file -> file.getFileName().toString().startsWith(store)).toList()) {
                contents.append(new String(Files.readAllBytes(file), StandardCharsets.ISO_8859_1));
            }
            return contents.toString();
        }
    }

    private StorageFactory factory(String mode) {
        EmulatorConfig config = mock(EmulatorConfig.class, RETURNS_DEEP_STUBS);
        when(config.defaultAccountId()).thenReturn("000000000000");
        when(config.storage().persistentPath()).thenReturn(directory.toString());
        when(config.storage().wal().compactionIntervalMs()).thenReturn(3_600_000L);
        ServiceConfigAccess access = mock(ServiceConfigAccess.class);
        when(access.storageMode(anyString())).thenReturn(mode);
        when(access.storageFlushInterval(anyString())).thenReturn(3_600_000L);
        return new StorageFactory(config, access);
    }
}
