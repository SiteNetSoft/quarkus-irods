package org.sitenetsoft.quarkus.irods.runtime;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.ServerSocket;

import org.junit.jupiter.api.Test;
import org.sitenetsoft.quarkus.irods.client.IrodsClient;
import org.sitenetsoft.quarkus.irods.client.Negotiation;
import org.sitenetsoft.quarkus.irods.client.IrodsClientOptions;
import org.sitenetsoft.quarkus.irods.runtime.devui.IrodsJsonRpcService;

import io.smallrye.mutiny.Uni;
import io.vertx.core.Vertx;

/** The Dev UI service must answer, not throw, when the server cannot be reached. */
class IrodsJsonRpcServiceTest {

    @Test
    void notConnectedShapeWhenTheServerIsDown() throws Exception {
        int closedPort;
        try (ServerSocket s = new ServerSocket(0)) {
            closedPort = s.getLocalPort();
        }
        Vertx vertx = Vertx.vertx();
        IrodsClient client = IrodsClient.create(vertx, IrodsClientOptions.builder()
                .host("localhost").port(closedPort).zone("tempZone").username("rods")
                .negotiation(Negotiation.REFUSE).build(), () -> Uni.createFrom().item(
                        new org.sitenetsoft.quarkus.irods.client.IrodsCredentials.Password("pw")));
        try {
            IrodsJsonRpcService service = new IrodsJsonRpcService();
            service.setClient(client);
            IrodsJsonRpcService.Info info = service.info().await().indefinitely();
            assertThat(info.connected()).isFalse();
            assertThat(info.zone()).isEqualTo("tempZone");
            assertThat(info.relVersion()).isNull();
            assertThat(info.error()).isNotBlank().doesNotContain("pw'");
            assertThat(info.pool()).isNotNull();
        } finally {
            client.close();
            vertx.close().toCompletionStage().toCompletableFuture().join();
        }
    }

    @Test
    void notConnectedShapeWhenTheClientCannotBeBuilt() {
        IrodsJsonRpcService service = new IrodsJsonRpcService();
        service.setClient(null);
        IrodsJsonRpcService.Info info = service.info().await().indefinitely();
        assertThat(info.connected()).isFalse();
        assertThat(info.error()).isNotBlank();
    }
}
