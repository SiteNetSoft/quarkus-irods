package org.sitenetsoft.quarkus.irods.it;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.ByteArrayInputStream;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import org.irods.irods4j.authentication.NativeAuthPlugin;
import org.irods.irods4j.authentication.Password;
import org.irods.irods4j.high_level.connection.IRODSConnection;
import org.irods.irods4j.high_level.connection.QualifiedUsername;
import org.irods.irods4j.high_level.io.IRODSDataObjectInputStream;
import org.irods.irods4j.high_level.io.IRODSDataObjectOutputStream;
import org.irods.irods4j.low_level.api.IRODSApi.ConnectionOptions;
import org.junit.jupiter.api.Test;
import org.sitenetsoft.quarkus.irods.client.BlockingIrodsClient;
import org.sitenetsoft.quarkus.irods.client.model.ReadOptions;
import org.sitenetsoft.quarkus.irods.client.model.WriteOptions;
import org.sitenetsoft.quarkus.irods.runtime.IrodsConfig;

import io.quarkus.test.junit.QuarkusTest;
import jakarta.inject.Inject;

/**
 * Bytes written by our client must be readable by irods4j, and the reverse. irods4j's own client
 * is blocking, so it runs on a plain worker thread, never on a Vert.x event loop.
 */
@QuarkusTest
public class InteropTest {

    @Inject
    BlockingIrodsClient ours;

    @Inject
    IrodsConfig config;

    private static byte[] payload() {
        byte[] data = new byte[2 * 1024 * 1024 + 5];
        new Random(99).nextBytes(data);
        return data;
    }

    /** Runs {@code work} against an authenticated irods4j connection on its own thread. */
    private interface Work<T> {
        T run(IRODSConnection conn) throws Exception;
    }

    private <T> T withIrods4j(Work<T> work) throws Exception {
        return CompletableFuture.supplyAsync(() -> {
            // The Dev Service sets these; the image has no TLS, so the client refuses negotiation.
            try (IRODSConnection conn = new IRODSConnection(new ConnectionOptions())) {
                String user = config.username().orElseThrow();
                String zone = config.zone().orElseThrow();
                conn.connect(config.host(), config.port(), new QualifiedUsername(user, zone));
                conn.authenticate(new NativeAuthPlugin(),
                        NativeAuthPlugin.initAuthArguments(new Password(config.password().orElseThrow())));
                return work.run(conn);
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        }).get();
    }

    private String freshPath() {
        return "/" + config.zone().orElseThrow() + "/home/" + config.username().orElseThrow()
                + "/interop-" + UUID.randomUUID() + ".bin";
    }

    @Test
    void ourWriteIrods4jRead() throws Exception {
        byte[] data = payload();
        String path = freshPath();
        CompletableFuture.runAsync(() -> ours.write(path, new ByteArrayInputStream(data), WriteOptions.defaults()))
                .get();

        byte[] back = withIrods4j(conn -> {
            try (IRODSDataObjectInputStream in = new IRODSDataObjectInputStream(conn.getRcComm(), path)) {
                return in.readAllBytes();
            }
        });
        assertThat(back).isEqualTo(data);
    }

    @Test
    void irods4jWriteOurRead() throws Exception {
        byte[] data = payload();
        String path = freshPath();
        withIrods4j(conn -> {
            try (IRODSDataObjectOutputStream out = new IRODSDataObjectOutputStream(conn.getRcComm(), path, true,
                    false)) {
                out.write(data);
            }
            return null;
        });

        byte[] back = CompletableFuture.supplyAsync(() -> {
            try (var in = ours.read(path, ReadOptions.defaults())) {
                return in.readAllBytes();
            } catch (java.io.IOException e) {
                throw new java.io.UncheckedIOException(e);
            }
        }).get();
        assertThat(back).isEqualTo(data);
    }
}
