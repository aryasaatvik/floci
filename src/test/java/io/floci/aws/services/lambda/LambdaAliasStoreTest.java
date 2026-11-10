package io.floci.aws.services.lambda;

import io.floci.aws.services.lambda.model.LambdaAlias;
import io.floci.aws.services.lambda.model.LambdaUrlConfig;
import io.floci.core.storage.InMemoryStorage;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertTrue;

class LambdaAliasStoreTest {

    private final LambdaAliasStore store = new LambdaAliasStore(new InMemoryStorage<String, LambdaAlias>());

    @Test
    void anAccountResetForgetsOnlyThatAccountsAliasUrls() {
        save("100000000001", "f", "cleared");
        save("100000000002", "g", "kept");

        store.resetAccount("100000000001");

        assertTrue(store.getByUrlId("cleared").isEmpty());
        assertTrue(store.getByUrlId("kept").isPresent());
    }

    private void save(String account, String function, String urlId) {
        LambdaAlias alias = new LambdaAlias();
        alias.setFunctionName(function);
        alias.setName("live");
        alias.setAliasArn("arn:aws:lambda:us-east-1:" + account + ":function:" + function + ":live");
        LambdaUrlConfig url = new LambdaUrlConfig();
        url.setFunctionUrl("http://" + urlId + ".lambda-url.us-east-1.test/");
        alias.setUrlConfig(url);
        store.save("us-east-1", alias);
    }
}
