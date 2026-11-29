package org.sitenetsoft.quarkus.irods.client;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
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
import io.vertx.core.AbstractVerticle;
import io.vertx.core.DeploymentOptions;
import io.vertx.core.Promise;
import io.vertx.core.ThreadingModel;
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
        // The streaming entry points refuse too, before any I/O.
        for (Runnable call : List.<Runnable>of(
                () -> client.read(base + "/x", ReadOptions.defaults()),
                () -> client.list(base, ListOptions.defaults()),
                () -> client.write(base + "/x", new ByteArrayInputStream(new byte[1]), WriteOptions.defaults()))) {
            CompletableFuture<Throwable> t = new CompletableFuture<>();
            vertx.runOnContext(v -> {
                try {
                    call.run();
                    t.complete(null);
                } catch (Throwable e) {
                    t.complete(e);
                }
            });
            assertThat(t.get(5, TimeUnit.SECONDS)).isInstanceOf(IllegalStateException.class);
        }
    }

    /** Runs {@code body} in the handler of a verticle with the given threading model, within 20 s. */
    private void runInVerticle(ThreadingModel model, Runnable body) throws Exception {
        CompletableFuture<Throwable> outcome = new CompletableFuture<>();
        AbstractVerticle verticle = new AbstractVerticle() {
            @Override
            public void start(Promise<Void> startPromise) {
                startPromise.complete();
                vertx.runOnContext(v -> {
                    try {
                        body.run();
                        outcome.complete(null);
                    } catch (Throwable t) {
                        outcome.complete(t);
                    }
                });
            }
        };
        vertx.deployVerticle(verticle, new DeploymentOptions().setThreadingModel(model))
                .toCompletionStage().toCompletableFuture().get(10, TimeUnit.SECONDS);
        // Before the fix this timed out: the result hop queued behind the blocked handler.
        assertThat(outcome.get(20, TimeUnit.SECONDS)).isNull();
    }

    private void statAndRead() {
        client.write(base + "/v.bin", new ByteArrayInputStream(new byte[] { 1, 2, 3 }), WriteOptions.defaults());
        assertThat(client.stat(base + "/v.bin").size()).isEqualTo(3);
        try (InputStream in = client.read(base + "/v.bin", ReadOptions.defaults())) {
            assertThat(in.readAllBytes()).containsExactly(1, 2, 3);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        try (Stream<IrodsEntry> entries = client.list(base, ListOptions.defaults())) {
            assertThat(entries.count()).isEqualTo(1);
        }
    }

    @Test
    void worksFromWorkerVerticleContext() throws Exception {
        runInVerticle(ThreadingModel.WORKER, this::statAndRead);
    }

    @Test
    void worksFromVirtualThreadVerticleContext() throws Exception {
        runInVerticle(ThreadingModel.VIRTUAL_THREAD, this::statAndRead);
    }
}
