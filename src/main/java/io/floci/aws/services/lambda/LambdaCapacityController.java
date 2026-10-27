package io.floci.aws.services.lambda;

import io.floci.aws.core.common.MediaTypes;
import jakarta.inject.Inject;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.Produces;

/** Control-plane read of the physical Lambda execution environments {@link LambdaEnvironmentLimiter} counts. */
@Path("{prefix:(_floci|_localstack)}/capacity")
@Produces(MediaTypes.APPLICATION_JSON_UTF8)
public class LambdaCapacityController {

    private final LambdaEnvironmentLimiter environmentLimiter;

    @Inject
    public LambdaCapacityController(LambdaEnvironmentLimiter environmentLimiter) {
        this.environmentLimiter = environmentLimiter;
    }

    /** Names no function or invocation. */
    @GET
    public LambdaEnvironmentLimiter.Status capacity() {
        return environmentLimiter.status();
    }
}
