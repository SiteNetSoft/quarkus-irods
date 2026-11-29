package org.sitenetsoft.quarkus.irods.it;

import static org.assertj.core.api.Assertions.assertThat;

import org.irods.irods4j.low_level.protocol.packing_instructions.DataObjInp_PI;
import org.irods.irods4j.low_level.protocol.packing_instructions.KeyValPair_PI;
import org.irods.irods4j.low_level.protocol.packing_instructions.RodsObjStat_PI;
import org.junit.jupiter.api.Test;
import org.sitenetsoft.quarkus.irods.client.IrodsClient;
import org.sitenetsoft.quarkus.irods.client.IrodsClientOptions;
import org.sitenetsoft.quarkus.irods.client.IrodsCredentials;

import io.smallrye.mutiny.Uni;
import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;

/**
 * The low-level example from docs/modules/ROOT/pages/low-level.adoc, compiled as a consumer of
 * the extension sees it. This module declares no irods4j dependency of its own, so the example
 * compiles only because the runtime exposes irods4j as an {@code api} dependency (I5).
 */
class LowLevelExampleTest {

    /** The documented example, unchanged except for the return. */
    static Uni<RodsObjStat_PI> statThroughTheRawApi(IrodsClient irods) {
        // stat a path through the raw API (OBJ_STAT = 633)
        DataObjInp_PI in = new DataObjInp_PI();
        in.objPath = "/tempZone/home/rods";
        in.KeyValPair_PI = new KeyValPair_PI(); // an empty keyword list; the server requires the element
        return irods.withConnection(conn -> conn.request(633, in, Buffer.buffer()))
                .map(reply -> reply.body(RodsObjStat_PI.class));
    }

    @Test
    void documentedLowLevelExampleCompilesForAConsumer() throws Exception {
        Vertx vertx = Vertx.vertx();
        // Creating the client and the Uni opens no connection: both are lazy.
        IrodsClient irods = IrodsClient.create(vertx,
                IrodsClientOptions.builder().host("localhost").zone("tempZone").username("rods").build(),
                () -> Uni.createFrom().item(new IrodsCredentials.Password("unused")));
        try {
            assertThat(statThroughTheRawApi(irods)).isNotNull();
        } finally {
            irods.closeAsync().await().indefinitely();
            vertx.close().toCompletionStage().toCompletableFuture().get();
        }
    }
}
