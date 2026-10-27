package io.floci.aws.services.lambda;

import io.quarkus.test.junit.QuarkusTest;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static io.restassured.RestAssured.given;
import static org.hamcrest.Matchers.equalTo;

@QuarkusTest
class LambdaCapacityControllerIntegrationTest {

    @ParameterizedTest
    @ValueSource(strings = {"_floci", "_localstack"})
    void reportsPhysicalLambdaEnvironmentsWithTheUncappedSentinel(String prefix) {
        given()
            .when().get("/" + prefix + "/capacity")
            .then()
                .statusCode(200)
                .body("configuredLimit", equalTo(0))
                .body("total", equalTo(0))
                .body("active", equalTo(0))
                .body("idle", equalTo(0))
                .body("retiring", equalTo(0))
                .body("queued", equalTo(0))
                .body("available", equalTo(Integer.MAX_VALUE));
    }
}
