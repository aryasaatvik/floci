package io.floci.aws.lifecycle;

import com.github.dockerjava.api.DockerClient;
import io.floci.aws.core.common.AccountActivity;
import io.floci.aws.core.common.docker.ContainerLifecycleManager;
import io.quarkus.test.InjectMock;
import io.quarkus.test.junit.QuarkusTest;
import io.restassured.response.ValidatableResponse;
import io.restassured.specification.RequestSpecification;
import jakarta.inject.Inject;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.Map;

import static io.restassured.RestAssured.given;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.not;

/** The reset and reclaim endpoints over real stores, as a local lifecycle tool calls them. */
@QuarkusTest
class AccountStateIntegrationTest {

    private static final String ACCOUNT = "731000000001";
    private static final String OTHER = "731000000002";

    @InjectMock
    ContainerLifecycleManager containers;

    @Inject
    AccountActivity activity;

    @BeforeEach
    void noContainers() {
        Mockito.when(containers.getDockerClient())
                .thenReturn(Mockito.mock(DockerClient.class, Mockito.RETURNS_DEEP_STUBS));
    }

    @Test
    void reclaimAndResetRemoveOneAccountAndLeaveItUsable() {
        for (String account : new String[] {ACCOUNT, OTHER}) {
            createQueue(account, "kept-" + account);
            s3(account).when().put("/state-" + account).then().statusCode(200);
            s3(account).body("payload").when().put("/state-" + account + "/key").then().statusCode(200);
        }
        publishThroughTopic(ACCOUNT, "before");

        given().when().get("/_floci/info").then().statusCode(200)
                .body("capabilities.accountStateReset", equalTo(true))
                .body("capabilities.accountStateReclaim", equalTo(true));
        String reclaim = "/_floci/state/accounts/" + ACCOUNT + "/reclaim";
        given().when().get(reclaim).then().statusCode(200)
                .body("accountId", equalTo(ACCOUNT))
                .body("eligible", equalTo(true))
                .body("blocker", equalTo(null));
        given().when().post(reclaim).then().statusCode(400);
        given().header("X-Floci-Confirm-Account", OTHER).when().post(reclaim).then().statusCode(400);
        given().when().post("/_floci/state/accounts/123/reset").then().statusCode(400);
        try (AccountActivity.Permit held = activity.tryReclaim(ACCOUNT)) {
            sqs(ACCOUNT, "ListQueues", Map.of()).statusCode(409);
        }

        given().header("X-Floci-Confirm-Account", ACCOUNT).when().post(reclaim).then().statusCode(200)
                .body("status", equalTo("OK"))
                .body("accountId", equalTo(ACCOUNT));

        sqs(ACCOUNT, "ListQueues", Map.of()).statusCode(200).body(not(containsString("kept-" + ACCOUNT)));
        sqs(OTHER, "ListQueues", Map.of()).statusCode(200).body(containsString("kept-" + OTHER));
        s3(ACCOUNT).when().get("/state-" + ACCOUNT + "/key").then().statusCode(404);
        s3(OTHER).when().get("/state-" + OTHER + "/key").then().statusCode(200).body(equalTo("payload"));

        // The account is cleared, not closed: it takes new resources and SNS still delivers to them.
        publishThroughTopic(ACCOUNT, "after-reclaim");
        given().when().post("/_localstack/state/accounts/" + ACCOUNT + "/reset").then().statusCode(200)
                .body("accountId", equalTo(ACCOUNT));
        sqs(ACCOUNT, "ListQueues", Map.of()).statusCode(200).body(not(containsString("delivery")));
        publishThroughTopic(ACCOUNT, "after-reset");
    }

    private static void publishThroughTopic(String account, String message) {
        createQueue(account, "delivery");
        String topic = "arn:aws:sns:us-east-1:" + account + ":delivery";
        request(account, "sns", "CreateTopic", Map.of("Name", "delivery")).statusCode(200);
        request(account, "sns", "Subscribe", Map.of("TopicArn", topic, "Protocol", "sqs",
                "Endpoint", "arn:aws:sqs:us-east-1:" + account + ":delivery")).statusCode(200);
        request(account, "sns", "Publish", Map.of("TopicArn", topic, "Message", message)).statusCode(200);
        sqs(account, "ReceiveMessage", Map.of("QueueUrl", "http://localhost/" + account + "/delivery",
                "WaitTimeSeconds", "5", "MaxNumberOfMessages", "10"))
                .statusCode(200).body(containsString(message));
    }

    private static void createQueue(String account, String name) {
        sqs(account, "CreateQueue", Map.of("QueueName", name)).statusCode(200);
    }

    private static ValidatableResponse sqs(String account, String action, Map<String, String> parameters) {
        return request(account, "sqs", action, parameters);
    }

    private static ValidatableResponse request(String account, String service, String action,
                                               Map<String, String> parameters) {
        return given()
                .header("Authorization", authorization(account, service))
                .contentType("application/x-www-form-urlencoded")
                .formParam("Action", action)
                .formParams(parameters)
                .when().post("/")
                .then();
    }

    private static RequestSpecification s3(String account) {
        return given().header("Authorization", authorization(account, "s3"));
    }

    private static String authorization(String account, String service) {
        return "AWS4-HMAC-SHA256 Credential=" + account + "/20260101/us-east-1/" + service
                + "/aws4_request, SignedHeaders=host, Signature=test";
    }
}
