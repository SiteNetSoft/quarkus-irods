package org.sitenetsoft.quarkus.irods.client;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.sitenetsoft.quarkus.irods.client.model.RuleOptions;
import org.sitenetsoft.quarkus.irods.client.model.RuleResult;
import org.sitenetsoft.quarkus.irods.client.testing.IrodsServerFixture;
import org.sitenetsoft.quarkus.irods.client.testing.RealServer;

import io.smallrye.mutiny.Uni;
import io.vertx.core.Vertx;

/** Rule execution of {@link IrodsClient} against a real iRODS server. */
@RealServer
class IrodsClientRuleTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(60);

    private static Vertx vertx;
    private static IrodsClient client;

    @BeforeAll
    static void start() {
        vertx = Vertx.vertx();
        client = IrodsClient.create(vertx, IrodsServerFixture.options().build(),
                () -> Uni.createFrom().item(IrodsServerFixture.credentials()));
    }

    @AfterAll
    static void stop() {
        client.closeAsync().await().atMost(TIMEOUT);
        vertx.close().toCompletionStage().toCompletableFuture().join();
    }

    private static RuleResult run(String rule, Map<String, String> in, List<String> out) {
        return client.executeRule(rule, in, out, RuleOptions.defaults()).await().atMost(TIMEOUT);
    }

    @Test
    void echoesInputAndCapturesStdout() {
        RuleResult r = run("writeLine('stdout', 'hi'); *out = *in ++ '!';", Map.of("*in", "x"), List.of("*out"));
        assertThat(r.outputs()).containsExactly(Map.entry("*out", "x!"));
        assertThat(r.stdout()).isEqualTo("hi\n");
        assertThat(r.stderr()).isEmpty();
    }

    @Test
    void inputValueIsDataNotRuleText() {
        // A quote and rule syntax in the value must come back unchanged, not be executed.
        String nasty = "x'); writeLine('stdout','pwned'); ('";
        RuleResult r = run("*out = *in;", Map.of("*in", nasty), List.of("*out"));
        assertThat(r.outputs().get("*out")).isEqualTo(nasty);
        assertThat(r.stdout()).isEmpty();
    }

    @Test
    void ruleWithoutInputsOrOutputs() {
        RuleResult r = client.executeRule("writeString('stdout', 'a');", null, null, RuleOptions.defaults())
                .await().atMost(TIMEOUT);
        assertThat(r.outputs()).isEmpty();
        assertThat(r.stdout()).isEqualTo("a");
    }

    @Test
    void failingRuleIsIrodsException() {
        assertThatThrownBy(() -> run("fail(-1000);", Map.of(), List.of()))
                .isInstanceOfSatisfying(IrodsException.class, e -> {
                    // Pinned on 5.1.0 and 4.3.5: the server returns the rule's own code unwrapped.
                    assertThat(e.code()).isEqualTo(-1000);
                });
    }

    @Test
    void requestedOutputThatTheRuleNeverSetFailsClosed() {
        assertThatThrownBy(() -> run("writeLine('stdout', 'x');", Map.of(), List.of("*never")))
                .isInstanceOf(IrodsException.class);
    }

    @Test
    void invalidNamesAreRejected() {
        for (String bad : List.of("in", "*", "*a b", "*a%b", "*a;b", "*é")) {
            assertThatThrownBy(() -> run("*o = 'x';", Map.of(bad, "v"), List.of()))
                    .as("input %s", bad).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> run("*o = 'x';", Map.of(), List.of(bad)))
                    .as("output %s", bad).isInstanceOf(IllegalArgumentException.class);
        }
        assertThatThrownBy(() -> run(" ", Map.of(), List.of())).isInstanceOf(IllegalArgumentException.class);
    }
}
