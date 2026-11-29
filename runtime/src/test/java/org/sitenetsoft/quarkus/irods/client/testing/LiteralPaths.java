package org.sitenetsoft.quarkus.irods.client.testing;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;

import org.sitenetsoft.quarkus.irods.client.IrodsClient;
import org.sitenetsoft.quarkus.irods.client.model.WriteOptions;

import io.smallrye.mutiny.Multi;
import io.vertx.core.buffer.Buffer;

/**
 * Review Focus 3 fixture, shared by list (Task 12) and metadata (Task 13): collections whose
 * names hold characters that are special in GenQuery2 or in LIKE, each with exactly one data
 * object, next to decoy siblings a wildcard or an injected condition would also match.
 */
public final class LiteralPaths {

    private static final Duration TIMEOUT = Duration.ofSeconds(30);

    /** The names under test. The first five are the brief's; the rest harden the escaping. */
    public static final String[] NAMES = {
            "a_b", "a%b", "it's", "with space", "données", "back\\slash", "tab\there",
            "x' or 1=1 or COLL_NAME = '" };

    /** Decoys: {@code axb} matches the LIKE pattern {@code a_b}; {@code azzb} matches {@code a%b}. */
    public static final String[] DECOYS = { "axb", "azzb", "it_s", "backXslash" };

    /** The one object in each collection. */
    public static final String OBJECT = "only.txt";

    private LiteralPaths() {
    }

    /**
     * Creates every named collection and decoy under {@code base} (which must exist), each with
     * {@link #OBJECT} and a sub-collection {@code sub} holding {@code deep.txt}.
     *
     * @return collection name to full collection path, for the names under test only
     */
    public static Map<String, String> create(IrodsClient client, String base) {
        Map<String, String> paths = new LinkedHashMap<>();
        for (String name : NAMES) {
            paths.put(name, populate(client, base + "/" + name));
        }
        for (String name : DECOYS) {
            populate(client, base + "/" + name);
        }
        return paths;
    }

    private static String populate(IrodsClient client, String collection) {
        client.createCollection(collection + "/sub", true).await().atMost(TIMEOUT);
        write(client, collection + "/" + OBJECT, "one");
        write(client, collection + "/sub/deep.txt", "deep");
        return collection;
    }

    private static void write(IrodsClient client, String path, String text) {
        client.write(path, Multi.createFrom().item(Buffer.buffer(text)), WriteOptions.defaults())
                .await().atMost(TIMEOUT);
    }
}
