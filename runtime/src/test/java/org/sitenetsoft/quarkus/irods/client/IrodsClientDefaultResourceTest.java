package org.sitenetsoft.quarkus.irods.client;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.sitenetsoft.quarkus.irods.client.model.CopyOptions;
import org.sitenetsoft.quarkus.irods.client.model.OpenMode;
import org.sitenetsoft.quarkus.irods.client.model.OpenOptions;
import org.sitenetsoft.quarkus.irods.client.model.QueryOptions;
import org.sitenetsoft.quarkus.irods.client.model.RemoveOptions;
import org.sitenetsoft.quarkus.irods.client.model.WriteOptions;
import org.sitenetsoft.quarkus.irods.client.testing.IrodsServerFixture;
import org.sitenetsoft.quarkus.irods.client.testing.RealServer;

import io.smallrye.mutiny.Multi;
import io.smallrye.mutiny.Uni;
import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;

/**
 * {@link IrodsClientOptions#defaultResource()} (quarkus.irods.default-resource) against a real
 * server: new data objects go to altResc instead of the server's default demoResc, and an
 * explicit resource in the call still wins (I1).
 */
@RealServer
class IrodsClientDefaultResourceTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(60);
    private static final byte[] DATA = "default resource".getBytes(StandardCharsets.UTF_8);

    private static Vertx vertx;
    private static IrodsClient client;

    private String base;

    @BeforeAll
    static void start() {
        vertx = Vertx.vertx();
        client = IrodsClient.create(vertx, IrodsServerFixture.options().defaultResource("altResc").build(),
                () -> Uni.createFrom().item(IrodsServerFixture.credentials()));
    }

    @AfterAll
    static void stop() throws Exception {
        client.closeAsync().await().atMost(TIMEOUT);
        vertx.close().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
    }

    @BeforeEach
    void makeBase() {
        base = "/tempZone/home/rods/dr-" + UUID.randomUUID();
        client.createCollection(base, true).await().atMost(TIMEOUT);
    }

    @AfterEach
    void removeBase() {
        client.removeCollection(base, new RemoveOptions(true, true)).await().atMost(TIMEOUT);
    }

    /** The resources holding a replica of base/name. */
    private List<List<String>> resourcesOf(String name) {
        return client.query("SELECT RESC_NAME WHERE COLL_NAME = '" + base + "' AND DATA_NAME = '" + name + "'",
                QueryOptions.defaults()).await().atMost(TIMEOUT).rows();
    }

    private static Multi<Buffer> data() {
        return Multi.createFrom().item(Buffer.buffer(DATA));
    }

    @Test
    void writeUsesTheDefaultResource() {
        client.write(base + "/w", data(), WriteOptions.defaults()).await().atMost(TIMEOUT);
        assertThat(resourcesOf("w")).containsExactly(List.of("altResc"));
    }

    @Test
    void explicitResourceWinsOverTheDefault() {
        client.write(base + "/e", data(), new WriteOptions(false, "demoResc", false)).await().atMost(TIMEOUT);
        assertThat(resourcesOf("e")).containsExactly(List.of("demoResc"));
    }

    @Test
    void overwritingAnObjectElsewhereKeepsItsOneReplica() {
        // A default, not a target: the existing replica on demoResc is overwritten in place, and
        // no second replica appears on altResc (what destRescName or rescName would do).
        client.write(base + "/x", data(), new WriteOptions(false, "demoResc", false)).await().atMost(TIMEOUT);
        client.write(base + "/x", data(), WriteOptions.defaults()).await().atMost(TIMEOUT);
        assertThat(resourcesOf("x")).containsExactly(List.of("demoResc"));
    }

    @Test
    void writeParallelUsesTheDefaultResource() {
        client.writeParallel(base + "/p", DATA.length, range -> Multi.createFrom().item(
                Buffer.buffer(DATA).getBuffer((int) range.offset(), (int) (range.offset() + range.length()))),
                2, WriteOptions.defaults()).await().atMost(TIMEOUT);
        assertThat(resourcesOf("p")).containsExactly(List.of("altResc"));
    }

    @Test
    void openForWriteUsesTheDefaultResource() {
        var stream = client.open(base + "/o", OpenMode.WRITE_TRUNCATE, OpenOptions.defaults()).await().atMost(TIMEOUT);
        stream.write(Buffer.buffer(DATA)).await().atMost(TIMEOUT);
        stream.close(true, true, false).await().atMost(TIMEOUT);
        assertThat(resourcesOf("o")).containsExactly(List.of("altResc"));
    }

    @Test
    void copyUsesTheDefaultResource() {
        client.write(base + "/src", data(), new WriteOptions(false, "demoResc", false)).await().atMost(TIMEOUT);
        client.copy(base + "/src", base + "/dst", CopyOptions.defaults()).await().atMost(TIMEOUT);
        assertThat(resourcesOf("dst")).containsExactly(List.of("altResc"));
    }
}
