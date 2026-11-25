package org.sitenetsoft.quarkus.irods.client;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.irods.irods4j.low_level.protocol.packing_instructions.GeneralAdminInp_PI;
import org.irods.irods4j.low_level.protocol.packing_instructions.ModAVUMetadataInp_PI;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.sitenetsoft.quarkus.irods.client.internal.GenQuery2;
import org.sitenetsoft.quarkus.irods.client.model.AclOperation;
import org.sitenetsoft.quarkus.irods.client.model.Avu;
import org.sitenetsoft.quarkus.irods.client.model.AvuOperation;
import org.sitenetsoft.quarkus.irods.client.model.AvuOperation.Op;
import org.sitenetsoft.quarkus.irods.client.model.IrodsEntity;
import org.sitenetsoft.quarkus.irods.client.model.Permission;
import org.sitenetsoft.quarkus.irods.client.model.QueryOptions;
import org.sitenetsoft.quarkus.irods.client.model.WriteOptions;
import org.sitenetsoft.quarkus.irods.client.testing.IrodsServerFixture;
import org.sitenetsoft.quarkus.irods.client.testing.LiteralPaths;
import org.sitenetsoft.quarkus.irods.client.testing.RealServer;

import io.smallrye.mutiny.Multi;
import io.smallrye.mutiny.Uni;
import io.smallrye.mutiny.helpers.test.AssertSubscriber;
import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;

/** AVU metadata and ACLs of {@link IrodsClient} against a real iRODS server. */
@RealServer
class IrodsClientMetadataAclTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(60);
    /** rcGeneralAdmin, used here only to create and remove test users. */
    private static final int GENERAL_ADMIN = 701;

    private static Vertx vertx;
    private static IrodsClient client;

    private String base;
    private String file;
    private String alice;
    private String bob;

    @BeforeAll
    static void start() {
        vertx = Vertx.vertx();
        client = IrodsClient.create(vertx, IrodsServerFixture.options().build(),
                () -> Uni.createFrom().item(IrodsServerFixture.credentials()));
    }

    @AfterAll
    static void stop() {
        client.close();
        vertx.close().toCompletionStage().toCompletableFuture().join();
    }

    @BeforeEach
    void freshCollection() {
        base = "/tempZone/home/rods/m-" + UUID.randomUUID();
        client.createCollection(base, false).await().atMost(TIMEOUT);
        file = base + "/f.txt";
        put(file, "x");
    }

    @AfterEach
    void removeUsers() {
        // Users are unique per run, so a rerun on the shared container never collides.
        for (String user : new String[] { alice, bob }) {
            if (user != null) {
                adminUser("rm", user);
            }
        }
        alice = null;
        bob = null;
    }

    @Test
    void addListRemoveAvuOnDataObject() {
        IrodsEntity obj = new IrodsEntity.DataObject(file);
        client.addMetadata(obj, new Avu("color", "red", "rgb")).await().atMost(TIMEOUT);
        client.addMetadata(obj, new Avu("size", "10", null)).await().atMost(TIMEOUT);

        // Ordered by attribute, value, unit. A missing unit reads back as the empty string.
        assertThat(avus(obj)).containsExactly(new Avu("color", "red", "rgb"), new Avu("size", "10", ""));

        client.removeMetadata(obj, new Avu("color", "red", "rgb")).await().atMost(TIMEOUT);
        assertThat(avus(obj)).containsExactly(new Avu("size", "10", ""));
    }

    @Test
    void setReplacesValue() {
        IrodsEntity obj = new IrodsEntity.DataObject(file);
        client.addMetadata(obj, new Avu("state", "one", null)).await().atMost(TIMEOUT);
        client.addMetadata(obj, new Avu("state", "two", null)).await().atMost(TIMEOUT);
        client.addMetadata(obj, new Avu("other", "keep", null)).await().atMost(TIMEOUT);

        client.setMetadata(obj, new Avu("state", "three", "u")).await().atMost(TIMEOUT);

        // imeta set: every value of "state" is replaced by the one; other attributes stay.
        assertThat(avus(obj)).containsExactly(new Avu("other", "keep", ""), new Avu("state", "three", "u"));
    }

    @Test
    void avuOnCollection() {
        IrodsEntity coll = new IrodsEntity.Collection(base);
        client.addMetadata(coll, new Avu("project", "alpha", null)).await().atMost(TIMEOUT);
        assertThat(avus(coll)).containsExactly(new Avu("project", "alpha", ""));
        // The data object inside has none of it.
        assertThat(avus(new IrodsEntity.DataObject(file))).isEmpty();
    }

    @Test
    void avuOnResourceAndUser() {
        IrodsEntity resc = new IrodsEntity.Resource("altResc");
        String attr = "t-" + UUID.randomUUID();
        try {
            client.addMetadata(resc, new Avu(attr, "v", null)).await().atMost(TIMEOUT);
            assertThat(avus(resc)).contains(new Avu(attr, "v", ""));
        } finally {
            client.removeMetadata(resc, new Avu(attr, "v", null)).await().atMost(TIMEOUT);
        }
        assertThat(avus(resc)).doesNotContain(new Avu(attr, "v", ""));

        alice = newUser("alice");
        IrodsEntity user = new IrodsEntity.User(alice);
        client.addMetadata(user, new Avu("dept", "physics", null)).await().atMost(TIMEOUT);
        assertThat(avus(user)).containsExactly(new Avu("dept", "physics", ""));
    }

    @Test
    void metadataOfAMissingEntityFailsNotFound() {
        assertThatThrownBy(() -> avus(new IrodsEntity.DataObject(base + "/nope")))
                .isInstanceOf(IrodsNotFoundException.class);
        assertThatThrownBy(() -> avus(new IrodsEntity.Collection(base + "/nope")))
                .isInstanceOf(IrodsNotFoundException.class);
        assertThatThrownBy(() -> avus(new IrodsEntity.Resource("no-such-resc")))
                .isInstanceOf(IrodsNotFoundException.class);
        assertThatThrownBy(() -> avus(new IrodsEntity.User("no-such-user")))
                .isInstanceOf(IrodsNotFoundException.class);
        // An existing entity without metadata is simply empty.
        assertThat(avus(new IrodsEntity.DataObject(file))).isEmpty();
    }

    @Test
    void avuValidationOnWritesOnly() {
        IrodsEntity obj = new IrodsEntity.DataObject(file);
        for (Avu bad : new Avu[] { new Avu(" ", "v", null), new Avu("a", "", null), new Avu(null, "v", null),
                new Avu("a", null, null), null }) {
            assertThatThrownBy(() -> client.addMetadata(obj, bad).await().atMost(TIMEOUT))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> client.setMetadata(obj, bad).await().atMost(TIMEOUT))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        assertThatThrownBy(() -> client.atomicMetadata(obj, List.of(new AvuOperation(Op.ADD, new Avu("a", " ", null))))
                .await().atMost(TIMEOUT)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> client.addMetadata(null, new Avu("a", "v", null)).await().atMost(TIMEOUT))
                .isInstanceOf(IllegalArgumentException.class);
    }

    /** An AVU written by another tool, with a blank value, must read back, not break the stream. */
    @Test
    void metadataReadsAvuWithBlankValueWrittenByRawRequest() {
        IrodsEntity obj = new IrodsEntity.DataObject(file);
        ModAVUMetadataInp_PI in = new ModAVUMetadataInp_PI();
        in.arg0 = "add";
        in.arg1 = "-d";
        in.arg2 = file;
        in.arg3 = "emptyval";
        in.arg4 = "   ";
        in.arg5 = "";
        in.KeyValPair_PI = new org.sitenetsoft.quarkus.irods.client.internal.Kvp().build();
        client.withConnection(conn -> conn.request(706, in, Buffer.buffer())).await().atMost(TIMEOUT);
        client.addMetadata(obj, new Avu("zlast", "v", null)).await().atMost(TIMEOUT);

        assertThat(avus(obj)).containsExactly(new Avu("emptyval", "   ", ""), new Avu("zlast", "v", ""));
    }

    @Test
    void specialCharactersRoundTripThroughPlainAndAtomicPaths() {
        String odd = "a\"b\\c'\u00e9";
        IrodsEntity obj = new IrodsEntity.DataObject(file);
        client.addMetadata(obj, new Avu(odd + "1", odd, odd)).await().atMost(TIMEOUT);
        client.atomicMetadata(obj, List.of(new AvuOperation(Op.ADD, new Avu(odd + "2", odd, odd))))
                .await().atMost(TIMEOUT);
        assertThat(avus(obj)).containsExactly(new Avu(odd + "1", odd, odd), new Avu(odd + "2", odd, odd));

        client.removeMetadata(obj, new Avu(odd + "1", odd, odd)).await().atMost(TIMEOUT);
        client.atomicMetadata(obj, List.of(new AvuOperation(Op.REMOVE, new Avu(odd + "2", odd, odd))))
                .await().atMost(TIMEOUT);
        assertThat(avus(obj)).isEmpty();
    }

    @Test
    void metadataStreamsEveryPageInOrder() {
        IrodsEntity obj = new IrodsEntity.DataObject(file);
        // More than two pages of 100, added in one atomic batch.
        client.atomicMetadata(obj, java.util.stream.IntStream.range(0, 250)
                .mapToObj(i -> new AvuOperation(Op.ADD, new Avu("a%03d".formatted(i), "v", null))).toList())
                .await().atMost(TIMEOUT);

        AssertSubscriber<Avu> sub = client.metadata(obj).subscribe().withSubscriber(AssertSubscriber.create(5));
        sub.awaitItems(5, TIMEOUT);
        assertThat(sub.getItems()).extracting(Avu::attribute).containsExactly("a000", "a001", "a002", "a003", "a004");
        sub.request(1000).awaitCompletion(TIMEOUT);
        assertThat(sub.getItems()).extracting(Avu::attribute)
                .containsExactlyElementsOf(java.util.stream.IntStream.range(0, 250).mapToObj("a%03d"::formatted).toList());
    }

    @Test
    void atomicMetadataAppliesAdds() {
        IrodsEntity obj = new IrodsEntity.DataObject(file);
        client.addMetadata(obj, new Avu("old", "x", null)).await().atMost(TIMEOUT);
        client.atomicMetadata(obj, List.of(
                new AvuOperation(Op.ADD, new Avu("n1", "v1", "u")),
                new AvuOperation(Op.ADD, new Avu("n2", "v2", null)),
                new AvuOperation(Op.REMOVE, new Avu("old", "x", null)))).await().atMost(TIMEOUT);
        assertThat(avus(obj)).containsExactly(new Avu("n1", "v1", "u"), new Avu("n2", "v2", ""));
    }

    /**
     * PINNED server behaviour (observed on 5.1.0, re-checked on 4.3.5): inside an atomic batch a
     * removal of an AVU that is not there is NOT an error. It is a no-op, and the other operations
     * of the batch are applied. (The plain removeMetadata of a missing AVU does fail.)
     */
    @Test
    void atomicMetadataRemovalOfMissingAvuIsANoOpAndTheRestIsApplied() {
        IrodsEntity obj = new IrodsEntity.DataObject(file);
        client.atomicMetadata(obj, List.of(
                new AvuOperation(Op.ADD, new Avu("n1", "v1", null)),
                new AvuOperation(Op.ADD, new Avu("n2", "v2", null)),
                new AvuOperation(Op.REMOVE, new Avu("missing", "nope", null)))).await().atMost(TIMEOUT);
        assertThat(avus(obj)).containsExactly(new Avu("n1", "v1", ""), new Avu("n2", "v2", ""));

        assertThatThrownBy(() -> client.removeMetadata(obj, new Avu("missing", "nope", null))
                .await().atMost(TIMEOUT)).isInstanceOf(IrodsException.class);
    }

    /** A batch whose last operation the server rejects (an attribute name far too long) changes nothing. */
    @Test
    void atomicMetadataAppliesAllOrNothing() {
        IrodsEntity obj = new IrodsEntity.DataObject(file);
        assertThatThrownBy(() -> client.atomicMetadata(obj, List.of(
                new AvuOperation(Op.ADD, new Avu("n1", "v1", null)),
                new AvuOperation(Op.ADD, new Avu("n2", "v2", null)),
                new AvuOperation(Op.ADD, new Avu("x".repeat(3000), "v", null)))).await().atMost(TIMEOUT))
                .isInstanceOf(IrodsException.class);
        // The failure rolled back the two valid adds.
        assertThat(avus(obj)).isEmpty();
    }

    @Test
    void metadataForLiteralPaths() {
        Map<String, String> paths = LiteralPaths.create(client, base);
        for (Map.Entry<String, String> e : paths.entrySet()) {
            String coll = e.getValue();
            String tag = e.getKey();
            IrodsEntity c = new IrodsEntity.Collection(coll);
            IrodsEntity o = new IrodsEntity.DataObject(coll + "/" + LiteralPaths.OBJECT);
            client.addMetadata(c, new Avu("kind", "coll:" + tag, null)).await().atMost(TIMEOUT);
            client.addMetadata(o, new Avu("kind", "obj:" + tag, null)).await().atMost(TIMEOUT);

            // Exactly its own AVU: no decoy (a_b vs axb, a%b vs azzb), no injected condition.
            assertThat(avus(c)).as(tag).containsExactly(new Avu("kind", "coll:" + tag, ""));
            assertThat(avus(o)).as(tag).containsExactly(new Avu("kind", "obj:" + tag, ""));
        }
        for (String decoy : LiteralPaths.DECOYS) {
            assertThat(avus(new IrodsEntity.Collection(base + "/" + decoy))).as(decoy).isEmpty();
            assertThat(avus(new IrodsEntity.DataObject(base + "/" + decoy + "/" + LiteralPaths.OBJECT)))
                    .as(decoy).isEmpty();
        }
    }

    @Test
    void setPermissionReadThenRevoke() {
        alice = newUser("alice");
        assertThat(accessOf(file, alice)).isEmpty();

        client.setPermission(file, alice, null, Permission.READ, false).await().atMost(TIMEOUT);
        assertThat(accessOf(file, alice)).hasSize(1);
        assertThat(accessOf(file, alice).get(0)).containsIgnoringCase("read");

        client.setPermission(file, alice, null, Permission.NULL, false).await().atMost(TIMEOUT);
        assertThat(accessOf(file, alice)).isEmpty();
    }

    @Test
    void setPermissionWithZoneInUserNameAndConflictRefused() {
        alice = newUser("alice");
        client.setPermission(file, alice + "#tempZone", null, Permission.READ, false).await().atMost(TIMEOUT);
        assertThat(accessOf(file, alice)).hasSize(1);
        assertThatThrownBy(() -> client.setPermission(file, alice + "#tempZone", "tempZone", Permission.NULL, false)
                .await().atMost(TIMEOUT)).isInstanceOf(IllegalArgumentException.class);
        client.setPermission(file, alice, "tempZone", Permission.NULL, false).await().atMost(TIMEOUT);
        assertThat(accessOf(file, alice)).isEmpty();
    }

    @Test
    void setPermissionRecursiveReachesChildren() {
        alice = newUser("alice");
        client.createCollection(base + "/sub", false).await().atMost(TIMEOUT);
        put(base + "/sub/deep.txt", "d");

        client.setPermission(base, alice, null, Permission.WRITE, true).await().atMost(TIMEOUT);
        assertThat(accessOf(base + "/sub/deep.txt", alice)).hasSize(1);

        // The grant was not inherited by an object created afterwards, and a non-recursive
        // revoke on the collection leaves the children alone.
        put(base + "/later.txt", "l");
        assertThat(accessOf(base + "/later.txt", alice)).isEmpty();
        client.setPermission(base, alice, null, Permission.NULL, false).await().atMost(TIMEOUT);
        assertThat(accessOf(base + "/sub/deep.txt", alice)).hasSize(1);
    }

    @Test
    void atomicAclGrantsTwoUsers() {
        alice = newUser("alice");
        bob = newUser("bob");
        client.atomicAcl(file, List.of(new AclOperation(alice, Permission.READ),
                new AclOperation(bob, Permission.WRITE))).await().atMost(TIMEOUT);
        assertThat(accessOf(file, alice)).hasSize(1);
        assertThat(accessOf(file, bob)).hasSize(1);

        client.atomicAcl(file, List.of(new AclOperation(alice, Permission.NULL))).await().atMost(TIMEOUT);
        assertThat(accessOf(file, alice)).isEmpty();
        assertThat(accessOf(file, bob)).hasSize(1);
    }

    // ---- helpers ----

    private List<Avu> avus(IrodsEntity entity) {
        return client.metadata(entity).collect().asList().await().atMost(TIMEOUT);
    }

    /** Access names a user holds on a data object, read from the DATA_ACCESS_* columns. */
    private List<String> accessOf(String path, String user) {
        int slash = path.lastIndexOf('/');
        return client.query("select DATA_ACCESS_PERM_NAME where COLL_NAME = " + GenQuery2.literal(path.substring(0, slash))
                + " and DATA_NAME = " + GenQuery2.literal(path.substring(slash + 1))
                + " and DATA_ACCESS_USER_NAME = " + GenQuery2.literal(user), QueryOptions.defaults())
                .await().atMost(TIMEOUT).rows().stream().map(r -> r.get(0)).distinct().toList();
    }

    private String newUser(String prefix) {
        String name = prefix + "-" + UUID.randomUUID().toString().substring(0, 8);
        adminUser("add", name);
        return name;
    }

    /** rcGeneralAdmin "add user" / "rm user" through the escape hatch. */
    private void adminUser(String action, String name) {
        GeneralAdminInp_PI in = new GeneralAdminInp_PI();
        in.arg0 = action;
        in.arg1 = "user";
        in.arg2 = name;
        in.arg3 = action.equals("add") ? "rodsuser" : "tempZone";
        in.arg4 = action.equals("add") ? "tempZone" : "";
        in.arg5 = "";
        in.arg6 = "";
        in.arg7 = "";
        in.arg8 = "";
        in.arg9 = "";
        client.withConnection(conn -> conn.request(GENERAL_ADMIN, in, Buffer.buffer()))
                .await().atMost(TIMEOUT);
    }

    private void put(String path, String text) {
        client.write(path, Multi.createFrom().item(Buffer.buffer(text)), WriteOptions.defaults())
                .await().atMost(TIMEOUT);
    }
}
