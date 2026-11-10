package io.floci.aws.lifecycle;

import com.github.dockerjava.api.DockerClient;
import com.github.dockerjava.api.model.Container;
import io.floci.aws.config.EmulatorConfig;
import io.floci.aws.core.common.AccountActivity;
import io.floci.aws.core.common.AccountPurgeable;
import io.floci.aws.core.common.AccountResettable;
import io.floci.aws.core.common.AwsException;
import io.floci.aws.core.common.docker.ContainerLifecycleManager;
import io.floci.aws.core.storage.StorageFactory;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.InOrder;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.Mockito.*;

class AccountReclaimTest {

    private static final String ACCOUNT = "111111111111";

    @TempDir Path directory;

    private final AccountActivity activity = new AccountActivity();
    private final AccountResettable service = mock(AccountResettable.class);
    private final AccountPurgeable purgeable = mock(AccountPurgeable.class);
    private final StorageFactory storage = mock(StorageFactory.class);
    private final DockerClient docker = mock(DockerClient.class, RETURNS_DEEP_STUBS);
    private AccountReclaim accounts;

    @BeforeEach
    void setUp() {
        EmulatorConfig config = mock(EmulatorConfig.class, RETURNS_DEEP_STUBS);
        when(config.storage().persistentPath()).thenReturn(directory.resolve("data").toString());
        when(config.storage().mode()).thenReturn("persistent");
        when(config.services().lambda().codePath()).thenReturn(directory.resolve("code").toString());
        ContainerLifecycleManager containers = mock(ContainerLifecycleManager.class);
        when(containers.getDockerClient()).thenReturn(docker);
        accounts = new AccountReclaim(activity, config,
                () -> new AccountReclaim.Services(List.of(service), List.of(purgeable)), containers, storage);
    }

    @Test
    void previewSizesTheAccountsPayloadsAndCode() throws IOException {
        write(directory.resolve("data/s3/.accounts").resolve(ACCOUNT).resolve("bucket/object"), "12345");
        write(directory.resolve("data/s3/.accounts/222222222222/bucket/object"), "other");
        write(directory.resolve("code").resolve(ACCOUNT).resolve("fn/index.js"), "123");

        assertEquals(new AccountReclaim.Preview(ACCOUNT, true, null, 5, 3), accounts.preview(ACCOUNT));
    }

    @Test
    void reclaimClearsRuntimeStateBeforeTheStoresWhileTheAccountIsFenced() throws IOException {
        doAnswer(invocation -> assertThrows(AwsException.class, () -> activity.beginWork(ACCOUNT)))
                .when(service).resetAccount(ACCOUNT);

        assertTrue(accounts.reclaim(ACCOUNT));

        InOrder order = inOrder(service, purgeable, storage);
        order.verify(service).checkAccountReset(ACCOUNT);
        order.verify(service).resetAccount(ACCOUNT);
        order.verify(purgeable).purgeAccount(ACCOUNT);
        order.verify(storage).clearAccount(ACCOUNT);
        activity.beginWork(ACCOUNT).close();
    }

    @Test
    void workInFlightRefusesAndChangesNothing() throws IOException {
        try (AccountActivity.Permit request = activity.beginWork(ACCOUNT)) {
            assertFalse(accounts.reclaim(ACCOUNT));
            assertEquals("account-busy", accounts.preview(ACCOUNT).blocker());
        }
        verify(service, never()).resetAccount(ACCOUNT);
        verifyNoInteractions(purgeable, storage);
    }

    @Test
    void aBusyServiceRefusesBothResetAndReclaim() throws IOException {
        doThrow(new AwsException("ConflictException", "busy", 409)).when(service).checkAccountReset(ACCOUNT);

        assertFalse(accounts.reclaim(ACCOUNT));
        assertEquals(409, assertThrows(AwsException.class, () -> accounts.reset(ACCOUNT)).getHttpStatus());
        assertFalse(accounts.preview(ACCOUNT).eligible());

        verify(service, never()).resetAccount(ACCOUNT);
        verifyNoInteractions(purgeable, storage);
    }

    @Test
    void containersOfTheAccountRefuseReclaim() throws IOException {
        when(docker.listContainersCmd().withShowAll(true).withLabelFilter(anyMap()).exec())
                .thenReturn(List.of(mock(Container.class)));

        assertFalse(accounts.reclaim(ACCOUNT));

        verifyNoInteractions(purgeable, storage);
    }

    private static void write(Path file, String contents) throws IOException {
        Files.createDirectories(file.getParent());
        Files.writeString(file, contents);
    }
}
