package org.sitenetsoft.quarkus.irods.client.internal;

import java.time.Instant;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.Supplier;

import org.irods.irods4j.low_level.api.IRODSErrorCodes;
import org.sitenetsoft.quarkus.irods.client.IrodsException;
import org.sitenetsoft.quarkus.irods.client.model.IrodsEntry;
import org.sitenetsoft.quarkus.irods.client.model.IrodsObjectType;
import org.sitenetsoft.quarkus.irods.client.model.ListOptions;

import io.smallrye.mutiny.Multi;
import io.smallrye.mutiny.Uni;

/**
 * Lists a collection with two paged GenQuery2 queries: sub-collections first, then data objects.
 * <p>
 * <b>Literal matching.</b> The collection path goes into every query as an escaped literal
 * ({@link GenQuery2#literal}), and the recursive case uses a LIKE prefix with its wildcard
 * characters escaped ({@link GenQuery2#likePrefix}). On top of that, every returned row is
 * checked on the client against the exact path or the exact prefix {@code collection + "/"}, so
 * a decoy such as {@code axb} next to {@code a_b} can never leak into a listing, even if a
 * database ignored the LIKE escapes.
 * <p>
 * <b>Order and paging.</b> Both queries have a total ORDER BY, so offset paging neither skips nor
 * repeats rows. A data object appears once per replica in the catalog; the replicas of one object
 * are neighbours in the order (replica number is the last sort key), so the entry is emitted for
 * the first and the rest, even across a page boundary, are dropped.
 */
public final class Listing {

    private Listing() {
    }

    /** Lists {@code collection}; {@code runPage} runs one complete GenQuery2 query. */
    public static Multi<IrodsEntry> list(Function<String, Uni<List<List<String>>>> runPage,
            Supplier<Uni<IrodsObjectType>> typeOfPath, String collection, ListOptions opts) {
        if (opts.pageSize() < 1) {
            throw new IllegalArgumentException("pageSize must be at least 1: " + opts.pageSize());
        }
        String coll = GenQuery2.trimTrailingSlashes(collection);
        String prefix = coll.equals("/") ? "/" : coll + "/";
        boolean recursive = opts.recursive();

        String collectionsQuery = "select COLL_NAME, COLL_MODIFY_TIME where "
                + (recursive
                        ? "COLL_NAME like " + GenQuery2.literal(GenQuery2.likePrefix(coll))
                        : "COLL_PARENT_NAME = " + GenQuery2.literal(coll))
                + " order by COLL_NAME";
        String objectsQuery = "select COLL_NAME, DATA_NAME, DATA_SIZE, DATA_MODIFY_TIME, DATA_REPL_NUM where "
                + (recursive
                        ? "(COLL_NAME = " + GenQuery2.literal(coll)
                                + " or COLL_NAME like " + GenQuery2.literal(GenQuery2.likePrefix(coll)) + ")"
                        : "COLL_NAME = " + GenQuery2.literal(coll))
                + " order by COLL_NAME, DATA_NAME, DATA_REPL_NUM";

        Multi<IrodsEntry> collections = GenQuery2.stream(runPage, collectionsQuery, opts.pageSize())
                .filter(row -> isListedCollection(row.get(0), coll, prefix, recursive))
                .map(row -> new IrodsEntry(row.get(0), IrodsObjectType.COLLECTION, 0, time(row.get(1))));

        Multi<IrodsEntry> objects = Multi.createFrom().deferred(() -> {
            AtomicReference<String> previous = new AtomicReference<>();
            return GenQuery2.stream(runPage, objectsQuery, opts.pageSize())
                    .filter(row -> row.get(0).equals(coll) || (recursive && row.get(0).startsWith(prefix)))
                    .map(row -> new IrodsEntry(join(row.get(0), row.get(1)), IrodsObjectType.DATA_OBJECT,
                            row.get(2) == null ? 0 : Long.parseLong(row.get(2)), time(row.get(3))))
                    // Replica rows of one object are adjacent: keep the first.
                    .filter(entry -> !entry.path().equals(previous.getAndSet(entry.path())));
        });

        // The objects query starts only after the collections are done. An empty listing proves
        // nothing (a typo and an empty collection look alike), so then ask what the path is.
        return Multi.createFrom().deferred(() -> {
            AtomicBoolean any = new AtomicBoolean();
            return Multi.createBy().concatenating().streams(collections, objects)
                    .invoke(entry -> any.set(true))
                    .onCompletion().switchTo(() -> any.get() ? Multi.createFrom().<IrodsEntry>empty()
                            : typeOfPath.get().onItem().transformToMulti(type -> {
                                if (type == IrodsObjectType.COLLECTION) {
                                    return Multi.createFrom().<IrodsEntry>empty();
                                }
                                return Multi.createFrom().<IrodsEntry>failure(new IrodsException(
                                        IRODSErrorCodes.NOT_A_COLLECTION, "NOT_A_COLLECTION",
                                        "Not a collection: " + collection, List.of()));
                            }));
        });
    }

    private static boolean isListedCollection(String name, String coll, String prefix, boolean recursive) {
        if (name.equals(coll) || !name.startsWith(prefix)) {
            return false;
        }
        // Direct children have no further slash after the prefix.
        return recursive || name.indexOf('/', prefix.length()) < 0;
    }

    private static String join(String collection, String name) {
        return collection.equals("/") ? "/" + name : collection + "/" + name;
    }

    /** Catalog times are seconds since the epoch as decimal strings, zero-padded ("01795589509"). */
    private static Instant time(String seconds) {
        return seconds == null || seconds.isEmpty() ? null : Instant.ofEpochSecond(Long.parseLong(seconds));
    }
}
