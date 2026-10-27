package io.floci.aws.services.lambda.launcher;

import io.floci.aws.core.common.docker.ContainerStorageHelper;
import io.floci.aws.services.lambda.model.LambdaFunction;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Labels that attribute a Lambda container or code volume to its function without parsing its name,
 * for tooling outside Floci and for the startup reclaim. They are added to the {@code io.floci.*}
 * resource identity and ownership labels.
 */
final class LambdaDockerLabels {

    /** The function's name. */
    static final String FUNCTION = "io.floci.lambda.function";
    /** The function's {@code CodeSha256}, or its last-modified time when it has none. */
    static final String CODE = "io.floci.lambda.code";
    /** The execution environment: the function version's ARN. */
    static final String ENVIRONMENT = "io.floci.lambda.environment";

    static final String EXECUTION = "execution";
    static final String CODE_VOLUME = "code-volume";
    static final String CODE_POPULATOR = "code-populator";

    private LambdaDockerLabels() {
    }

    static Map<String, String> of(LambdaFunction fn, String component) {
        String codeSha = fn.getCodeSha256();
        String functionArn = fn.getFunctionArn();
        Map<String, String> labels = new LinkedHashMap<>();
        labels.put(ContainerStorageHelper.COMPONENT_LABEL, component);
        labels.put(FUNCTION, fn.getFunctionName());
        labels.put(CODE, codeSha == null || codeSha.isBlank() ? Long.toString(fn.getLastModified()) : codeSha);
        labels.put(ENVIRONMENT, functionArn == null || functionArn.isBlank()
                ? fn.getFunctionName() + ":" + fn.getVersion() : functionArn);
        return labels;
    }
}
