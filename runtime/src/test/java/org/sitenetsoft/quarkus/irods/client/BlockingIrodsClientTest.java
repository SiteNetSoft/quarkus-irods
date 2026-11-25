package org.sitenetsoft.quarkus.irods.client;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.time.Duration;
import java.util.List;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.sitenetsoft.quarkus.irods.client.model.IrodsEntry;
import org.sitenetsoft.quarkus.irods.client.model.QueryOptions;
import org.sitenetsoft.quarkus.irods.client.model.ListOptions;
import org.sitenetsoft.quarkus.irods.client.model.ReadOptions;
import org.sitenetsoft.quarkus.irods.client.model.RemoveOptions;
import org.sitenetsoft.quarkus.irods.client.model.WriteOptions;
import org.sitenetsoft.quarkus.irods.client.testing.IrodsServerFixture;
import org.sitenetsoft.quarkus.irods.client.testing.RealServer;

import io.smallrye.mutiny.Uni;
import io.vertx.core.Vertx;

/** {@link BlockingIrodsClient} against a real iRODS server. The test thread is not an event loop. */
@RealServer
class BlockingIrodsClientTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(60);
    private static final int MIB = 1024 * 1024;

    private static Vertx vertx;
    private static IrodsClient async;
    private static BlockingIrodsClient client;

    private String base;

    @BeforeAll
    static void start() {
        vertx = Vertx.vertx();
        async = IrodsClient.create(vertx, IrodsServerFixture.options().build(),
                () -> Uni.createFrom().item(IrodsServerFixture.credentials()));
        client = new BlockingIrodsClient(async);
    }

    @AfterAll
    static void stop() throws Exception {
        client.close();
        vertx.close().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
    }

    @BeforeEach
    void makeBase() {
        base = "/tempZone/home/rods/b-" + UUID.randomUUID();
        client.createCollection(base, true);
    }

    @AfterEach
    void removeBase() {
        client.removeCollection(base, new RemoveOptions(true, true));
    }

    private static byte[] randomBytes(int n) {
        byte[] data = new byte[n];
        new Random(7).nextBytes(data);
        return data;
    }

    private static void awaitNoActiveConnection() throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
        while (async.poolStats().active() != 0 && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }
        assertThat(async.poolStats().active()).isZero();
    }

    @Test
    void roundTripThroughStreams() throws Exception {
        byte[] data = randomBytes(5 * MIB);
        String path = base + "/round.bin";
        client.write(path, new ByteArrayInputStream(data), WriteOptions.defaults());
        assertThat(client.stat(path).size()).isEqualTo(data.length);
        try (InputStream in = client.read(path, ReadOptions.defaults())) {
            assertThat(in.readAllBytes()).isEqualTo(data);
        }
        awaitNoActiveConnection();
    }

    @Test
    void listAsStream() {
        client.write(base + "/a.txt", new ByteArrayInputStream(new byte[] { 1 }), WriteOptions.defaults());
        client.write(base + "/b.txt", new ByteArrayInputStream(new byte[] { 2 }), WriteOptions.defaults());
        try (Stream<IrodsEntry> entries = client.list(base, ListOptions.defaults())) {
            assertThat(entries.map(IrodsEntry::path)).containsExactly(base + "/a.txt", base + "/b.txt");
        }
    }

    @Test
    void earlyStreamCloseCancels() throws Exception {
        client.write(base + "/big.bin", new ByteArrayInputStream(randomBytes(9 * MIB)), WriteOptions.defaults());
        InputStream in = client.read(base + "/big.bin", ReadOptions.defaults());
        assertThat(in.read()).isGreaterThanOrEqualTo(0);
        in.close();
        awaitNoActiveConnection();
    }

    @Test
    void earlyListCloseReleasesConnection() throws Exception {
        for (int i = 0; i < 3; i++) {
            client.createCollection(base + "/c" + i, false);
        }
        try (Stream<IrodsEntry> entries = client.list(base, new ListOptions(false, 1))) {
            assertThat(entries.findFirst()).isPresent();
        }
        awaitNoActiveConnection();
    }

    @Test
    void failingInputStreamFailsTheWrite() {
        InputStream broken = new InputStream() {
            private int served;

            @Override
            public int read() throws IOException {
                throw new IOException("boom");
            }

            @Override
            public int read(byte[] b, int off, int len) throws IOException {
                if (served++ == 0) {
                    return 10;
                }
                throw new IOException("boom");
            }
        };
        String path = base + "/broken.bin";
        assertThatThrownBy(() -> client.write(path, broken, WriteOptions.defaults()))
                .hasRootCauseMessage("boom");
    }

    @Test
    void readOfMissingObjectFailsFromRead() throws Exception {
        try (InputStream in = client.read(base + "/missing", ReadOptions.defaults())) {
            assertThatThrownBy(in::read).isInstanceOf(IOException.class)
                    .hasCauseInstanceOf(IrodsNotFoundException.class);
        }
    }

    @Test
    void queryStreamAsStream() {
        try (Stream<List<String>> rows = client.queryStream("SELECT ZONE_NAME ORDER BY ZONE_NAME",
                QueryOptions.defaults())) {
            assertThat(rows.toList()).contains(List.of("tempZone"));
        }
    }

    @Test
    void callingOnEventLoopThrows() throws Exception {
        CompletableFuture<Throwable> thrown = new CompletableFuture<>();
        vertx.runOnContext(v -> {
            try {
                client.stat(base);
                thrown.complete(null);
            } catch (Throwable t) {
                thrown.complete(t);
            }
        });
        assertThat(thrown.get(5, TimeUnit.SECONDS)).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("must not be called on a Vert.x event-loop thread");
    }
}
