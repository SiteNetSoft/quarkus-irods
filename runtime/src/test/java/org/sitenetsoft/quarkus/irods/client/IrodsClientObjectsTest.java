package org.sitenetsoft.quarkus.irods.client;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.irods.irods4j.low_level.protocol.packing_instructions.DataObjInfo_PI;
import org.irods.irods4j.low_level.protocol.packing_instructions.DataObjInp_PI;
import org.irods.irods4j.low_level.protocol.packing_instructions.ModDataObjMeta_PI;
import org.irods.irods4j.low_level.protocol.packing_instructions.Genquery2Input_PI;
import org.irods.irods4j.low_level.protocol.packing_instructions.OpenedDataObjInp_PI;
import org.irods.irods4j.low_level.protocol.packing_instructions.STR_PI;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.sitenetsoft.quarkus.irods.client.connection.ApiNumbers;
import org.sitenetsoft.quarkus.irods.client.internal.Kvp;
import org.sitenetsoft.quarkus.irods.client.model.ChecksumOptions;
import org.sitenetsoft.quarkus.irods.client.model.CopyOptions;
import org.sitenetsoft.quarkus.irods.client.model.IrodsDataObjectStat;
import org.sitenetsoft.quarkus.irods.client.model.IrodsObjectType;
import org.sitenetsoft.quarkus.irods.client.model.RemoveOptions;
import org.sitenetsoft.quarkus.irods.client.model.TouchOptions;
import org.sitenetsoft.quarkus.irods.client.testing.IrodsServerFixture;
import org.sitenetsoft.quarkus.irods.client.testing.RealServer;

import io.smallrye.mutiny.Uni;
import io.vertx.core.Context;
import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;

/** Object and collection operations of {@link IrodsClient} against a real iRODS server. */
@RealServer
class IrodsClientObjectsTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(30);

    private static Vertx vertx;
    private static IrodsClient client;

    /** A fresh collection per test: /tempZone/home/rods/t-<uuid>. */
    private String base;

    @BeforeAll
    static void start() {
        vertx = Vertx.vertx();
        client = IrodsClient.create(vertx, IrodsServerFixture.options().build(),
                () -> Uni.createFrom().item(IrodsServerFixture.credentials()));
    }

    @AfterAll
    static void stop() throws Exception {
        client.closeAsync().await().atMost(TIMEOUT);
        vertx.close().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
    }

    @BeforeEach
    void makeBase() {
        base = "/tempZone/home/rods/t-" + UUID.randomUUID();
        client.createCollection(base, true).await().atMost(TIMEOUT);
    }

    @AfterEach
    void removeBase() {
        client.removeCollection(base, new RemoveOptions(true, true)).await().atMost(TIMEOUT);
    }

    @Test
    void createStatRemoveCollection() {
        String nested = base + "/a/b/c";
        client.createCollection(nested, true).await().atMost(TIMEOUT);

        assertThat(client.typeOf(nested).await().atMost(TIMEOUT)).isEqualTo(IrodsObjectType.COLLECTION);
        assertThat(client.exists(nested).await().atMost(TIMEOUT)).isTrue();

        client.removeCollection(base + "/a", new RemoveOptions(true, true)).await().atMost(TIMEOUT);
        assertThat(client.exists(nested).await().atMost(TIMEOUT)).isFalse();
    }

    @Test
    void statMissingIsNotFound() {
        assertThatThrownBy(() -> client.stat(base + "/missing").await().atMost(TIMEOUT))
                .isInstanceOf(IrodsNotFoundException.class);
    }

    @Test
    void typeOfOnMissingPathIsNotFound() {
        assertThatThrownBy(() -> client.typeOf(base + "/missing").await().atMost(TIMEOUT))
                .isInstanceOf(IrodsNotFoundException.class);
    }

    @Test
    void touchCreatesEmptyObject() {
        String path = base + "/empty.txt";
        client.touch(path, TouchOptions.defaults()).await().atMost(TIMEOUT);

        IrodsDataObjectStat stat = client.stat(path).await().atMost(TIMEOUT);
        assertThat(stat.type()).isEqualTo(IrodsObjectType.DATA_OBJECT);
        assertThat(stat.size()).isZero();
        assertThat(stat.path()).isEqualTo(path);
        assertThat(stat.owner()).isEqualTo("rods");
        assertThat(stat.ownerZone()).isEqualTo("tempZone");
        assertThat(stat.modified()).isAfter(Instant.now().minusSeconds(300));
    }

    @Test
    void touchWithMtimeSetsModifiedTime() {
        String path = base + "/old.txt";
        Instant mtime = Instant.ofEpochSecond(1_700_000_000L);
        client.touch(path, new TouchOptions(mtime, false)).await().atMost(TIMEOUT);

        assertThat(client.stat(path).await().atMost(TIMEOUT).modified()).isEqualTo(mtime);
    }

    @Test
    void touchNoCreateOnMissingObjectCreatesNothing() {
        // The server accepts the request and does nothing.
        String path = base + "/never.txt";
        client.touch(path, new TouchOptions(null, true)).await().atMost(TIMEOUT);
        assertThat(client.exists(path).await().atMost(TIMEOUT)).isFalse();
    }

    @Test
    void renameAndCopy() {
        String a = base + "/a.txt";
        String b = base + "/b.txt";
        String c = base + "/c.txt";
        client.touch(a, TouchOptions.defaults()).await().atMost(TIMEOUT);

        client.rename(a, b).await().atMost(TIMEOUT);
        assertThat(client.exists(a).await().atMost(TIMEOUT)).isFalse();
        assertThat(client.exists(b).await().atMost(TIMEOUT)).isTrue();

        client.copy(b, c, CopyOptions.defaults()).await().atMost(TIMEOUT);
        assertThat(client.exists(b).await().atMost(TIMEOUT)).isTrue();
        assertThat(client.exists(c).await().atMost(TIMEOUT)).isTrue();

        assertThatThrownBy(() -> client.copy(b, c, CopyOptions.defaults()).await().atMost(TIMEOUT))
                .isInstanceOf(IrodsException.class)
                .satisfies(e -> assertThat(((IrodsException) e).codeName()).isEqualTo("OVERWRITE_WITHOUT_FORCE_FLAG"));

        // With overwrite the same copy succeeds.
        client.copy(b, c, new CopyOptions(null, true)).await().atMost(TIMEOUT);
    }

    @Test
    void removeDataObject() {
        String a = base + "/gone.txt";
        client.touch(a, TouchOptions.defaults()).await().atMost(TIMEOUT);
        client.remove(a, new RemoveOptions(true, false)).await().atMost(TIMEOUT);
        assertThat(client.exists(a).await().atMost(TIMEOUT)).isFalse();
    }

    @Test
    void checksumReturnsSha256Prefix() {
        String a = base + "/sum.txt";
        client.touch(a, TouchOptions.defaults()).await().atMost(TIMEOUT);

        String sum = client.checksum(a, ChecksumOptions.defaults()).await().atMost(TIMEOUT);
        // The dev image uses SHA256.
        assertThat(sum).startsWith("sha2:");
    }

    @Test
    void replicateToAltResc() {
        String a = base + "/repl.txt";
        createWithContent(a, "hello iRODS");
        assertThat(client.stat(a).await().atMost(TIMEOUT).size()).isEqualTo(11);

        client.replicate(a, "altResc").await().atMost(TIMEOUT);

        // Typed queries arrive in Task 12: ask GenQuery2 (10221) directly. Reply: STR_PI holding JSON rows.
        String query = "SELECT DATA_REPL_NUM WHERE COLL_NAME = '" + base + "' AND DATA_NAME = 'repl.txt'";
        List<?> rows = client.withConnection(conn -> {
            Genquery2Input_PI input = new Genquery2Input_PI();
            input.query_string = query;
            return conn.request(ApiNumbers.GENQUERY2, input, Buffer.buffer())
                    .map(reply -> reply.body(STR_PI.class).myStr);
        }).map(json -> {
            try {
                return new ObjectMapper().readValue(json, List.class);
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        }).await().atMost(TIMEOUT);
        assertThat(rows).hasSize(2);
    }

    /**
     * Creates a data object with real bytes through raw legacy calls, because touch makes an object
     * with no file behind it and write() only arrives in Task 10: create (601) returns a descriptor
     * as intInfo, write (676) sends the bytes as payload, close (673) finishes it.
     */
    private static void createWithContent(String path, String text) {
        byte[] data = text.getBytes(java.nio.charset.StandardCharsets.UTF_8);
        client.withConnection(conn -> {
            DataObjInp_PI create = new DataObjInp_PI();
            create.objPath = path;
            create.createMode = 0644;
            create.openFlags = DataObjInp_PI.OpenFlags.O_RDWR;
            create.KeyValPair_PI = new Kvp().build();
            return conn.request(601, create, Buffer.buffer()).flatMap(created -> {
                OpenedDataObjInp_PI write = new OpenedDataObjInp_PI();
                write.l1descInx = created.intInfo();
                write.len = data.length;
                write.KeyValPair_PI = new Kvp().build();
                return conn.request(ApiNumbers.DATA_OBJ_WRITE, write, Buffer.buffer(data)).flatMap(w -> {
                    OpenedDataObjInp_PI close = new OpenedDataObjInp_PI();
                    close.l1descInx = created.intInfo();
                    close.KeyValPair_PI = new Kvp().build();
                    return conn.request(673, close, Buffer.buffer());
                });
            }).replaceWithVoid();
        }).await().atMost(TIMEOUT);
    }

    @Test
    void checksumUsesStoredValueUnlessForced() {
        String a = base + "/stored.txt";
        createWithContent(a, "checksum me");
        String real = client.checksum(a, ChecksumOptions.defaults()).await().atMost(TIMEOUT);
        setStoredChecksum(a, "sha2:BOGUS");

        // Without force the server answers with what the catalog holds.
        assertThat(client.checksum(a, ChecksumOptions.defaults()).await().atMost(TIMEOUT)).isEqualTo("sha2:BOGUS");
        // With force it reads the file again and replaces the catalog value.
        assertThat(client.checksum(a, new ChecksumOptions(true, false, null)).await().atMost(TIMEOUT))
                .isEqualTo(real);
        assertThat(client.checksum(a, ChecksumOptions.defaults()).await().atMost(TIMEOUT)).isEqualTo(real);
    }

    @Test
    void checksumVerifyFailsOnMismatchAndPassesOnMatch() {
        String a = base + "/verify.txt";
        createWithContent(a, "verify me");
        String real = client.checksum(a, ChecksumOptions.defaults()).await().atMost(TIMEOUT);

        assertThat(client.checksum(a, new ChecksumOptions(false, true, null)).await().atMost(TIMEOUT))
                .isEqualTo(real);

        setStoredChecksum(a, "sha2:BOGUS");
        assertThatThrownBy(() -> client.checksum(a, new ChecksumOptions(false, true, null)).await().atMost(TIMEOUT))
                .isInstanceOf(IrodsException.class);
    }

    @Test
    void checksumOfAGivenReplica() {
        String a = base + "/replica.txt";
        createWithContent(a, "replica");
        assertThat(client.checksum(a, new ChecksumOptions(false, false, 0)).await().atMost(TIMEOUT))
                .startsWith("sha2:");
        // There is no replica 7: the server must say so, not answer with another replica's checksum.
        assertThatThrownBy(() -> client.checksum(a, new ChecksumOptions(false, false, 7)).await().atMost(TIMEOUT))
                .isInstanceOf(IrodsException.class);
    }

    @Test
    void nonRecursiveRemoveOfNonEmptyCollectionFails() {
        String dir = base + "/full";
        client.createCollection(dir, true).await().atMost(TIMEOUT);
        client.touch(dir + "/x.txt", TouchOptions.defaults()).await().atMost(TIMEOUT);

        assertThatThrownBy(() -> client.removeCollection(dir, new RemoveOptions(true, false)).await().atMost(TIMEOUT))
                .isInstanceOf(IrodsException.class);
        assertThat(client.exists(dir).await().atMost(TIMEOUT)).isTrue();
        assertThat(client.exists(dir + "/x.txt").await().atMost(TIMEOUT)).isTrue();
    }

    /** Overwrites the catalog's checksum with rcModDataObjMeta (622), the same way irods4j's tests do. */
    private static void setStoredChecksum(String path, String checksum) {
        ModDataObjMeta_PI input = new ModDataObjMeta_PI();
        input.DataObjInfo_PI = new DataObjInfo_PI();
        input.DataObjInfo_PI.objPath = path;
        input.DataObjInfo_PI.KeyValPair_PI = new Kvp().build();
        input.KeyValPair_PI = new Kvp().put("chksum", checksum).build();
        client.withConnection(conn -> conn.request(622, input, Buffer.buffer())).await().atMost(TIMEOUT);
    }

    @Test
    void relativeAndBlankPathsAreRejected() {
        assertThatThrownBy(() -> client.stat("relative/path").await().atMost(TIMEOUT))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> client.exists(" ").await().atMost(TIMEOUT))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> client.remove(null, RemoveOptions.defaults()).await().atMost(TIMEOUT))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void serverInfoAndStatsAfterUse() {
        client.exists(base).await().atMost(TIMEOUT);
        assertThat(client.serverInfo()).isNotNull();
        assertThat(client.serverInfo().relVersion()).startsWith(IrodsServerFixture.releasePrefix());
        assertThat(client.poolStats().acquisitions()).isPositive();
    }

    @Test
    void resultIsDeliveredOnTheCallersContext() throws Exception {
        CompletableFuture<Boolean> sameContext = new CompletableFuture<>();
        Context ctx = vertx.getOrCreateContext();
        ctx.runOnContext(v -> {
            Context caller = Vertx.currentContext();
            client.exists(base).subscribe().with(
                    exists -> sameContext.complete(Vertx.currentContext() == caller),
                    sameContext::completeExceptionally);
        });
        assertThat(sameContext.get(30, TimeUnit.SECONDS)).isTrue();
    }

    @Test
    void closeOnEventLoopThreadIsRejected() throws Exception {
        CompletableFuture<Throwable> failure = new CompletableFuture<>();
        vertx.runOnContext(v -> {
            try {
                client.close();
                failure.complete(null);
            } catch (Throwable t) {
                failure.complete(t);
            }
        });
        assertThat(failure.get(5, TimeUnit.SECONDS)).isInstanceOf(IllegalStateException.class);
    }
}
