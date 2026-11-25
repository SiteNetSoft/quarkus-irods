package org.sitenetsoft.quarkus.irods.client;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.sitenetsoft.quarkus.irods.client.internal.GenQuery2;
import org.sitenetsoft.quarkus.irods.client.model.IrodsEntry;
import org.sitenetsoft.quarkus.irods.client.model.IrodsObjectType;
import org.sitenetsoft.quarkus.irods.client.model.ListOptions;
import org.sitenetsoft.quarkus.irods.client.model.QueryOptions;
import org.sitenetsoft.quarkus.irods.client.model.RemoveOptions;
import org.sitenetsoft.quarkus.irods.client.model.WriteOptions;
import org.sitenetsoft.quarkus.irods.client.testing.IrodsServerFixture;
import org.sitenetsoft.quarkus.irods.client.testing.LiteralPaths;
import org.sitenetsoft.quarkus.irods.client.testing.RealServer;

import io.smallrye.mutiny.Multi;
import io.smallrye.mutiny.Uni;
import io.smallrye.mutiny.helpers.test.AssertSubscriber;
import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;

/** GenQuery2, listing and specific queries of {@link IrodsClient} against a real iRODS server. */
@RealServer
class IrodsClientQueryTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(60);

    private static Vertx vertx;
    private static IrodsClient client;

    private String base;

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
        base = "/tempZone/home/rods/q-" + UUID.randomUUID();
        client.createCollection(base, false).await().atMost(TIMEOUT);
    }

    @Test
    void queryReturnsRows() {
        List<List<String>> rows = client.query("select COLL_NAME where COLL_NAME = '/tempZone/home/rods'",
                QueryOptions.defaults()).await().atMost(TIMEOUT).rows();
        assertThat(rows).containsExactly(List.of("/tempZone/home/rods"));
    }

    @Test
    void queryWithNoMatchIsEmptyNotAnError() {
        assertThat(client.query("select COLL_NAME where COLL_NAME = '/tempZone/nothing/here'",
                QueryOptions.defaults()).await().atMost(TIMEOUT).rows()).isEmpty();
    }

    @Test
    void queryStreamPages() {
        for (int i = 0; i < 25; i++) {
            put(base + String.format("/o%02d.txt", i), "x");
        }
        List<List<String>> rows = client.queryStream(
                "select DATA_NAME where COLL_NAME = " + GenQuery2.literal(base) + " order by DATA_NAME",
                new QueryOptions(null, 10)).collect().asList().await().atMost(TIMEOUT);
        assertThat(rows).hasSize(25);
        for (int i = 0; i < 25; i++) {
            assertThat(rows.get(i)).containsExactly(String.format("o%02d.txt", i));
        }
    }

    @Test
    void queryStreamFetchesAPageOnlyWhenDemanded() {
        for (int i = 0; i < 25; i++) {
            put(base + String.format("/o%02d.txt", i), "x");
        }
        AssertSubscriber<List<String>> sub = client.queryStream(
                "select DATA_NAME where COLL_NAME = " + GenQuery2.literal(base) + " order by DATA_NAME",
                new QueryOptions(null, 10)).subscribe().withSubscriber(AssertSubscriber.create(0));

        sub.request(10).awaitItems(10, TIMEOUT);
        assertThat(sub.getItems()).hasSize(10);

        // Page one is used up. Remove everything the next page would return: if the stream had
        // already fetched page two ahead of demand, those rows would still arrive.
        for (int i = 10; i < 25; i++) {
            client.remove(base + String.format("/o%02d.txt", i), new RemoveOptions(true, false))
                    .await().atMost(TIMEOUT);
        }
        sub.request(100).awaitCompletion(TIMEOUT);
        assertThat(sub.getItems()).hasSize(10);
    }

    @Test
    void queryStreamRejectsLimit() {
        assertThatThrownBy(() -> client.queryStream("select DATA_NAME limit 5", QueryOptions.defaults())
                .collect().asList().await().atMost(TIMEOUT)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> client.queryStream("select DATA_NAME OFFSET 5", QueryOptions.defaults())
                .collect().asList().await().atMost(TIMEOUT)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void queryStreamPastTheServersDefaultRowCap() {
        // Without LIMIT the server returns at most 256 rows; paged queries are not capped.
        List<Uni<Void>> creates = new ArrayList<>();
        for (int i = 0; i < 300; i++) {
            creates.add(client.createCollection(base + "/c" + i, false));
        }
        Uni.join().all(creates).andFailFast().await().atMost(TIMEOUT);
        long count = client.queryStream(
                "select COLL_NAME where COLL_PARENT_NAME = " + GenQuery2.literal(base) + " order by COLL_NAME",
                new QueryOptions(null, 1000)).collect().asList().await().atMost(TIMEOUT).size();
        assertThat(count).isEqualTo(300);
    }

    @Test
    void listDirectChildren() {
        put(base + "/f1.txt", "one");
        client.createCollection(base + "/s/t", true).await().atMost(TIMEOUT);
        put(base + "/s/f2.txt", "two");

        List<IrodsEntry> entries = client.list(base, ListOptions.defaults()).collect().asList()
                .await().atMost(TIMEOUT);

        assertThat(entries).extracting(IrodsEntry::path).containsExactlyInAnyOrder(base + "/f1.txt", base + "/s");
        IrodsEntry file = entries.stream().filter(e -> e.path().endsWith("f1.txt")).findFirst().orElseThrow();
        assertThat(file.type()).isEqualTo(IrodsObjectType.DATA_OBJECT);
        assertThat(file.size()).isEqualTo(3);
        assertThat(file.modified()).isNotNull();
        IrodsEntry coll = entries.stream().filter(e -> e.path().endsWith("/s")).findFirst().orElseThrow();
        assertThat(coll.type()).isEqualTo(IrodsObjectType.COLLECTION);
        assertThat(coll.size()).isZero();
    }

    @Test
    void listRecursive() {
        put(base + "/f1.txt", "one");
        client.createCollection(base + "/s/t", true).await().atMost(TIMEOUT);
        put(base + "/s/f2.txt", "two");
        put(base + "/s/t/f3.txt", "three");

        List<IrodsEntry> entries = client.list(base, new ListOptions(true, 2)).collect().asList()
                .await().atMost(TIMEOUT);

        assertThat(entries).extracting(IrodsEntry::path).containsExactlyInAnyOrder(
                base + "/f1.txt", base + "/s", base + "/s/t", base + "/s/f2.txt", base + "/s/t/f3.txt");
    }

    @Test
    void listOfAnEmptyCollectionIsEmpty() {
        assertThat(client.list(base, ListOptions.defaults()).collect().asList().await().atMost(TIMEOUT)).isEmpty();
    }

    @Test
    void listOfAMissingCollectionFailsNotFound() {
        assertThatThrownBy(() -> client.list(base + "/typo", ListOptions.defaults()).collect().asList()
                .await().atMost(TIMEOUT)).isInstanceOf(IrodsNotFoundException.class);
    }

    @Test
    void listOfADataObjectFailsNotACollection() {
        put(base + "/file.txt", "x");
        assertThatThrownBy(() -> client.list(base + "/file.txt", ListOptions.defaults()).collect().asList()
                .await().atMost(TIMEOUT)).isInstanceOf(IrodsException.class)
                .isNotInstanceOf(IrodsNotFoundException.class)
                .satisfies(e -> assertThat(((IrodsException) e).codeName()).isEqualTo("NOT_A_COLLECTION"));
    }

    @Test
    void queryWithMoreRowsThanTheServerDefaultCapIsNotTruncated() {
        List<Uni<Void>> creates = new ArrayList<>();
        for (int i = 0; i < 300; i++) {
            creates.add(client.createCollection(base + "/c" + i, false));
        }
        Uni.join().all(creates).andFailFast().await().atMost(TIMEOUT);
        // No LIMIT: the server alone would stop at 256 without a word.
        assertThat(rows("select COLL_NAME where COLL_PARENT_NAME = " + GenQuery2.literal(base))).hasSize(300);
    }

    @Test
    void listReplicatedObjectOnce() {
        put(base + "/r.txt", "replicated");
        client.replicate(base + "/r.txt", "altResc").await().atMost(TIMEOUT);

        List<IrodsEntry> entries = client.list(base, ListOptions.defaults()).collect().asList()
                .await().atMost(TIMEOUT);
        assertThat(entries).extracting(IrodsEntry::path).containsExactly(base + "/r.txt");
    }

    @Test
    void replicasSplitAcrossPagesAreStillOneEntry() {
        for (int i = 0; i < 4; i++) {
            put(base + "/r" + i + ".txt", "replicated");
            client.replicate(base + "/r" + i + ".txt", "altResc").await().atMost(TIMEOUT);
        }
        // Eight replica rows in pages of three: the pairs straddle the page boundaries.
        List<IrodsEntry> entries = client.list(base, new ListOptions(false, 3)).collect().asList()
                .await().atMost(TIMEOUT);
        assertThat(entries).extracting(IrodsEntry::path).containsExactly(
                base + "/r0.txt", base + "/r1.txt", base + "/r2.txt", base + "/r3.txt");
    }

    @Test
    void literalPathsAreNotPatterns() {
        Map<String, String> collections = LiteralPaths.create(client, base);
        assertThat(collections).hasSize(LiteralPaths.NAMES.length);

        for (Map.Entry<String, String> c : collections.entrySet()) {
            String path = c.getValue();
            List<String> direct = paths(client.list(path, ListOptions.defaults()));
            assertThat(direct).as("direct list of %s", c.getKey())
                    .containsExactlyInAnyOrder(path + "/" + LiteralPaths.OBJECT, path + "/sub");

            List<String> all = paths(client.list(path, new ListOptions(true, 2)));
            assertThat(all).as("recursive list of %s", c.getKey())
                    .containsExactlyInAnyOrder(path + "/" + LiteralPaths.OBJECT, path + "/sub",
                            path + "/sub/deep.txt");
        }
    }

    @Test
    void adversarialLiteralsMatchOnlyThemselves() {
        Map<String, String> collections = LiteralPaths.create(client, base);
        String injected = collections.get("x' or 1=1 or COLL_NAME = '");

        // The injected name finds exactly its own collection ...
        assertThat(rows("select COLL_NAME where COLL_NAME = " + GenQuery2.literal(injected)))
                .containsExactly(List.of(injected));
        // ... and a path that merely looks like an attack finds nothing at all.
        assertThat(rows("select COLL_NAME where COLL_NAME = " + GenQuery2.literal("/x' or 1=1 or COLL_NAME = '")))
                .isEmpty();
        assertThat(rows("select COLL_NAME where COLL_NAME = " + GenQuery2.literal(base + "/a\\"))).isEmpty();
        // Listing it as a collection does not leak the siblings: it simply does not exist.
        assertThatThrownBy(() -> paths(client.list("/x' or 1=1 or COLL_NAME = '", ListOptions.defaults())))
                .isInstanceOf(IrodsNotFoundException.class);
    }

    @Test
    void literalDoesNotAcceptWhatItCannotSafelyWrite() {
        assertThatThrownBy(() -> client.list(base + "/nul\0", ListOptions.defaults()).collect().asList()
                .await().atMost(TIMEOUT)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void specificQueryLs() {
        // "ls" is built in to 5.1.0 and 4.3.5: it lists the specific query aliases.
        List<List<String>> rows = client.specificQuery("ls", List.of()).await().atMost(TIMEOUT).rows();
        assertThat(rows).isNotEmpty();
        assertThat(rows).anySatisfy(row -> assertThat(row.get(0)).isEqualTo("ls"));
    }

    @Test
    void specificQueryUnknownAliasFails() {
        assertThatThrownBy(() -> client.specificQuery("nosuchalias", List.of()).await().atMost(TIMEOUT))
                .isInstanceOf(IrodsException.class).hasMessageContaining("CAT_UNKNOWN_SPECIFIC_QUERY");
    }

    @Test
    void specificQueryRejectsMoreThanTenArguments() {
        List<String> eleven = java.util.Collections.nCopies(11, "x");
        assertThatThrownBy(() -> client.specificQuery("ls", eleven).await().atMost(TIMEOUT))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private List<List<String>> rows(String query) {
        return client.query(query, QueryOptions.defaults()).await().atMost(TIMEOUT).rows();
    }

    private static List<String> paths(Multi<IrodsEntry> entries) {
        return entries.map(IrodsEntry::path).collect().asList().await().atMost(TIMEOUT);
    }

    private void put(String path, String text) {
        client.write(path, Multi.createFrom().item(Buffer.buffer(text)), WriteOptions.defaults())
                .await().atMost(TIMEOUT);
    }
}
