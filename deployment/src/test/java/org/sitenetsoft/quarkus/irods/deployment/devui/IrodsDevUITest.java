package org.sitenetsoft.quarkus.irods.deployment.devui;

import static org.assertj.core.api.Assertions.assertThat;

import org.jboss.shrinkwrap.api.asset.StringAsset;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import com.fasterxml.jackson.databind.JsonNode;

import io.quarkus.devui.tests.DevUIJsonRPCTest;
import io.quarkus.test.QuarkusDevModeTest;
import io.restassured.RestAssured;

/**
 * Dev mode: the card's JavaScript is served and the JSON-RPC method {@code info} answers. The host is a
 * closed port so no Dev Service starts and the answer is the "not connected" shape. The card's visual
 * rendering is not checked here (no browser).
 */
class IrodsDevUITest extends DevUIJsonRPCTest {

    @RegisterExtension
    static final QuarkusDevModeTest TEST = new QuarkusDevModeTest()
            .withApplicationRoot(jar -> jar.addAsResource(new StringAsset("""
                    quarkus.irods.devservices.enabled=false
                    quarkus.irods.host=localhost
                    quarkus.irods.port=1
                    quarkus.irods.zone=tempZone
                    quarkus.irods.username=rods
                    quarkus.irods.negotiation=refuse
                    """), "application.properties"));

    // The Dev UI namespace is groupId.artifactId; the Gradle-built extension descriptor has no groupId,
    // so it is just "quarkus-irods".
    private static final String NAMESPACE = "quarkus-irods";

    IrodsDevUITest() {
        super(NAMESPACE);
    }

    @Test
    void cardScriptIsServed() {
        // Unknown Dev UI paths answer 200 with the HTML shell, so check the content, not just the status.
        String js = RestAssured.get("/q/dev-ui/" + NAMESPACE + "/qwc-irods-card.js")
                .then().statusCode(200).extract().asString();
        assertThat(js).contains("customElements.define('qwc-irods-card'").doesNotContain("<html");
    }

    @Test
    void infoAnswersWhenServerIsDown() throws Exception {
        JsonNode info = executeJsonRPCMethod("info");
        assertThat(info.get("connected").asBoolean()).isFalse();
        assertThat(info.get("zone").asText()).isEqualTo("tempZone");
        assertThat(info.get("error").asText()).isNotBlank();
        assertThat(info.get("pool").get("active").asInt()).isZero();
    }
}
