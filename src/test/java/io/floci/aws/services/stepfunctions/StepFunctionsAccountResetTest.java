package io.floci.aws.services.stepfunctions;

import io.floci.aws.config.EmulatorConfig;
import io.floci.aws.core.common.AwsException;
import io.floci.aws.core.common.JacksonConfig;
import io.floci.aws.core.common.RegionResolver;
import io.floci.aws.core.common.ServiceConfigAccess;
import io.floci.aws.core.storage.AccountAwareStorageBackend;
import io.floci.aws.core.storage.StorageFactory;
import io.floci.aws.services.kms.KmsService;
import io.floci.aws.services.stepfunctions.model.Execution;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import tools.jackson.core.type.TypeReference;

import java.nio.file.Path;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.*;

class StepFunctionsAccountResetTest {

    @TempDir Path directory;

    @Test
    void aRunningExecutionRefusesTheResetOfItsOwnAccountOnly() {
        String target = "111111111111";
        String other = "222222222222";
        EmulatorConfig config = mock(EmulatorConfig.class, RETURNS_DEEP_STUBS);
        when(config.defaultAccountId()).thenReturn(target);
        when(config.storage().persistentPath()).thenReturn(directory.toString());
        ServiceConfigAccess access = mock(ServiceConfigAccess.class);
        when(access.storageMode(anyString())).thenReturn("memory");
        StorageFactory factory = new StorageFactory(config, access);
        StepFunctionsService service = new StepFunctionsService(factory, new RegionResolver("us-east-1", target),
                mock(AslExecutor.class), JacksonConfig.jsonMapper(), mock(SfnMockLoader.class),
                mock(StepFunctionsEventPublisher.class), mock(KmsService.class),
                mock(StepFunctionsKeyAuthorizer.class));
        AccountAwareStorageBackend<Execution> executions = factory.create("stepfunctions", "sfn-executions.json",
                new TypeReference<Map<String, Execution>>() {});
        Execution waiting = new Execution();
        waiting.setStatus("RUNNING");
        executions.putForAccount(target, "waiting", waiting);
        executions.putForAccount(other, "waiting", waiting);

        assertEquals(409, assertThrows(AwsException.class,
                () -> service.checkAccountReset(target)).getHttpStatus());

        Execution done = new Execution();
        done.setStatus("SUCCEEDED");
        executions.putForAccount(target, "waiting", done);
        assertDoesNotThrow(() -> service.checkAccountReset(target));
        factory.shutdownAll();
    }
}
