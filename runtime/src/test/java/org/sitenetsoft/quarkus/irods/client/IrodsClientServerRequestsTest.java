package org.sitenetsoft.quarkus.irods.client;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.sitenetsoft.quarkus.irods.client.model.IrodsObjectType;
import org.sitenetsoft.quarkus.irods.client.model.RemoveOptions;
import org.sitenetsoft.quarkus.irods.client.model.RuleOptions;
import org.sitenetsoft.quarkus.irods.client.model.RuleResult;
import org.sitenetsoft.quarkus.irods.client.model.WriteOptions;
import org.sitenetsoft.quarkus.irods.client.pool.PoolOptions;
import org.sitenetsoft.quarkus.irods.client.testing.IrodsServerFixture;
import org.sitenetsoft.quarkus.irods.client.testing.RealServer;

import io.smallrye.mutiny.Multi;
import io.smallrye.mutiny.Uni;
import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;

/**
 * Server-to-client requests inside one API call (C1), against a real server. The pool has a
 * single connection, so the call after the one under test runs on the same connection (or on its
 * replacement, if the first one was dropped) and proves the stream is still in step.
 */
@RealServer
class IrodsClientServerRequestsTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(120);

    private static Vertx vertx;
    private static IrodsClient client;

    @BeforeAll
    static void start() {
        vertx = Vertx.vertx();
        PoolOptions d = PoolOptions.defaults();
        PoolOptions one = new PoolOptions(1, d.acquireTimeout(), d.idleTimeout(), d.maxLifetime(),
                d.validationInterval());
        client = IrodsClient.create(vertx, IrodsServerFixture.options().pool(one).build(),
                () -> Uni.createFrom().item(IrodsServerFixture.credentials()));
    }

    @AfterAll
    static void stop() throws Exception {
        client.closeAsync().await().atMost(TIMEOUT);
        vertx.close().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
    }

    /**
     * A forced recursive remove makes the agent send a SYS_SVR_TO_CLI_COLL_STAT progress reply
     * after every 10 data objects it unlinks (FILE_CNT_PER_STAT_OUT in the server's objInfo.h)
     * and wait for the client's acknowledgement. 35 objects in two sub-collections give several
     * progress replies before the final one.
     */
    @Test
    void recursiveRemoveOfALargeCollectionThenAnotherCallOnTheSamePool() {
        String base = "/tempZone/home/rods/rm-" + UUID.randomUUID();
        client.createCollection(base + "/a", true).await().atMost(TIMEOUT);
        client.createCollection(base + "/b", true).await().atMost(TIMEOUT);
        for (int i = 0; i < 35; i++) {
            String path = base + (i % 2 == 0 ? "/a/" : "/b/") + "f" + i;
            Buffer data = Buffer.buffer(("object " + i).getBytes(StandardCharsets.UTF_8));
            client.write(path, Multi.createFrom().item(data), WriteOptions.defaults()).await().atMost(TIMEOUT);
        }

        client.removeCollection(base, new RemoveOptions(true, true)).await().atMost(TIMEOUT);

        // The next call on the single pooled connection gets its own, correct answer.
        assertThat(client.exists(base).await().atMost(TIMEOUT)).isFalse();
        assertThat(client.typeOf("/tempZone/home/rods").await().atMost(TIMEOUT))
                .isEqualTo(IrodsObjectType.COLLECTION);
    }

    /**
     * msiDataObjPut, run through executeRule, makes the agent ask the client to upload a local
     * file (SYS_SVR_TO_CLI_MSI_REQUEST). This client cannot serve that, so the call fails and the
     * connection is dropped; the next call works on a fresh connection.
     */
    @Test
    void clientSideMicroserviceRequestFailsClosed() {
        String target = "/tempZone/home/rods/msi-" + UUID.randomUUID();
        assertThatThrownBy(() -> client.executeRule(
                "msiDataObjPut('" + target + "', 'null', 'localPath=/no/such/file', *status);",
                null, null, RuleOptions.defaults()).await().atMost(TIMEOUT))
                .isInstanceOfSatisfying(IrodsConnectionException.class,
                        e -> assertThat(e.getMessage()).contains("client-side microservice"));

        RuleResult next = client.executeRule("*o = 'still in step';", Map.of(), List.of("*o"),
                RuleOptions.defaults()).await().atMost(TIMEOUT);
        assertThat(next.outputs()).containsEntry("*o", "still in step");
    }
}
