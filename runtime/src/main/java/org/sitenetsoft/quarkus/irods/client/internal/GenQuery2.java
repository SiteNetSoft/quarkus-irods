package org.sitenetsoft.quarkus.irods.client.internal;

// Request layout (Genquery2Input_PI) adapted from irods4j IRODSQuery.java (BSD-3-Clause)

import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.function.Function;
import java.util.regex.Pattern;

import org.irods.irods4j.low_level.api.IRODSErrorCodes;
import org.irods.irods4j.low_level.protocol.packing_instructions.Genquery2Input_PI;
import org.irods.irods4j.low_level.protocol.packing_instructions.STR_PI;
import org.sitenetsoft.quarkus.irods.client.IrodsException;
import org.sitenetsoft.quarkus.irods.client.connection.ApiNumbers;
import org.sitenetsoft.quarkus.irods.client.connection.IrodsConnection;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;

import io.smallrye.mutiny.Multi;
import io.smallrye.mutiny.Uni;
import io.vertx.core.buffer.Buffer;

/**
 * GenQuery2 (API 10221): running a query, writing safe literals into one, and paging.
 * <p>
 * <b>Literal rules, as accepted by real 5.1.0 and 4.3.5 servers</b> (probed, and pinned by
 * IrodsClientQueryTest):
 * <ul>
 * <li>A string literal is in single quotes. The only special character inside is the single
 * quote, written twice ({@code 'it''s'}). A backslash is an ordinary character: {@code '\'} is a
 * complete literal holding one backslash, and {@code \'} does not escape anything (it is a syntax
 * error).</li>
 * <li>In a {@code LIKE} pattern the server's database treats the backslash as the escape
 * character, so {@code \%}, {@code \_} and {@code \\} stand for a literal percent sign,
 * underscore and backslash. (GenQuery2 has no {@code ESCAPE} clause; it is a syntax error.)</li>
 * </ul>
 * The server's database may differ on LIKE escaping (PostgreSQL and MySQL use the backslash;
 * Oracle has no default). So callers must not rely on LIKE alone for literal matching: {@code
 * list} also checks every returned path against the exact prefix on the client.
 */
public final class GenQuery2 {

    /** What a query returns: rows of column values, any of which may be null. */
    private static final TypeReference<List<List<String>>> ROWS = new TypeReference<>() {
    };

    /** A string literal: quote, then any non-quote or doubled quote, then the closing quote (or the end). */
    private static final Pattern STRING_LITERAL = Pattern.compile("'(?:[^']|'')*'?");
    private static final Pattern PAGING_KEYWORD = Pattern.compile("\\b(?:limit|offset)\\b", Pattern.CASE_INSENSITIVE);

    private GenQuery2() {
    }

    /**
     * A quoted GenQuery2 string literal that the server reads back as exactly {@code s}, whatever
     * {@code s} holds: single quotes are doubled, nothing else needs escaping. Characters the
     * request cannot carry safely are refused with {@link IllegalArgumentException} instead of
     * guessed at: NUL and every other control character except tab and newline, DEL and the C1
     * controls, U+FFFE, U+FFFF and unpaired surrogates. The request is XML; the XML writer turns
     * several of these into numeric references (a carriage return becomes {@code &#xd;}) and the
     * server does not read them back, so they would silently match something else.
     */
    public static String literal(String s) {
        if (s == null) {
            throw new IllegalArgumentException("A GenQuery2 literal cannot be null");
        }
        StringBuilder out = new StringBuilder(s.length() + 2).append('\'');
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (isHighSurrogate(c) && i + 1 < s.length() && isLowSurrogate(s.charAt(i + 1))) {
                // A valid pair is one character outside the BMP: fine, copy both halves.
                out.append(c).append(s.charAt(++i));
                continue;
            }
            if (!isSafe(c)) {
                throw new IllegalArgumentException(
                        "Character U+%04X cannot be written into a GenQuery2 literal".formatted((int) c));
            }
            if (c == '\'') {
                out.append('\'');
            }
            out.append(c);
        }
        return out.append('\'').toString();
    }

    /**
     * False for characters the XML request would alter or cannot carry, so the server would not
     * read back what was written: C0 controls except tab and newline (NUL, CR, ...), DEL and the
     * C1 controls U+007F-U+009F, U+FFFE and U+FFFF, and unpaired surrogates (checked by the caller).
     */
    private static boolean isSafe(char c) {
        if (c < 0x20) {
            return c == '\t' || c == '\n';
        }
        return !(c >= 0x7F && c <= 0x9F) && c != 0xFFFE && c != 0xFFFF
                && !isHighSurrogate(c) && !isLowSurrogate(c);
    }

    private static boolean isHighSurrogate(char c) {
        return Character.isHighSurrogate(c);
    }

    private static boolean isLowSurrogate(char c) {
        return Character.isLowSurrogate(c);
    }

    /**
     * A LIKE pattern matching every path below {@code collection}: the collection, a slash and
     * anything. A trailing slash on {@code collection} is dropped. The backslash, percent sign
     * and underscore of the collection are escaped with a backslash so they match themselves.
     * The result is a pattern, not a literal: pass it through {@link #literal}.
     */
    public static String likePrefix(String collection) {
        String trimmed = trimTrailingSlashes(collection);
        StringBuilder out = new StringBuilder(trimmed.length() + 2);
        for (int i = 0; i < trimmed.length(); i++) {
            char c = trimmed.charAt(i);
            if (c == '\\' || c == '%' || c == '_') {
                out.append('\\');
            }
            out.append(c);
        }
        // The root is already "/"; every other collection needs the slash added.
        return out.append(trimmed.equals("/") ? "%" : "/%").toString();
    }

    /** The collection without trailing slashes; "/" stays "/" (the root has no slash to drop). */
    public static String trimTrailingSlashes(String collection) {
        int end = collection.length();
        while (end > 1 && collection.charAt(end - 1) == '/') {
            end--;
        }
        return collection.substring(0, end);
    }

    /** Most rows {@link #executeBounded} returns; a larger result fails instead of being cut. */
    public static final int MAX_QUERY_ROWS = 10000;

    /**
     * Runs a query that has no LIMIT of its own so that a result is never silently cut: the server
     * would stop at 256 rows without saying so. {@code limit max+1} is appended; if more than
     * {@code max} rows come back the result fails with an {@link IrodsException}. A query that
     * already has LIMIT or OFFSET runs as written.
     *
     * @param runQuery runs one complete query
     */
    public static Uni<List<List<String>>> executeBounded(Function<String, Uni<List<List<String>>>> runQuery,
            String query, int max) {
        if (hasPagingClause(query)) {
            return runQuery.apply(query);
        }
        return runQuery.apply(query + " limit " + (max + 1)).map(rows -> {
            if (rows.size() > max) {
                throw new IrodsException(IRODSErrorCodes.SYS_INVALID_INPUT_PARAM, "SYS_INVALID_INPUT_PARAM",
                        "The query returned more than " + max + " rows; use queryStream", List.of());
            }
            return rows;
        });
    }

    /** True if the query has a LIMIT or OFFSET keyword outside its string literals, in any case. */
    public static boolean hasPagingClause(String query) {
        return PAGING_KEYWORD.matcher(STRING_LITERAL.matcher(query).replaceAll("''")).find();
    }

    /**
     * Runs one query on {@code conn} and returns its rows. {@code zone} null or blank means the
     * connected server's zone. No rows is an empty list. A query without LIMIT is capped
     * by the server at 256 rows, silently; {@link #executeBounded} and {@link #stream} avoid that.
     */
    public static Uni<List<List<String>>> execute(IrodsConnection conn, String query, String zone) {
        Genquery2Input_PI input = new Genquery2Input_PI();
        input.query_string = query;
        // Null is left out of the request (irods4j marks the field NON_NULL): the server's own zone.
        input.zone = zone == null || zone.isBlank() ? null : zone;
        // sql_only and column_mappings stay 0: run the query, do not just describe it.
        return conn.request(ApiNumbers.GENQUERY2, input, Buffer.buffer())
                .map(reply -> {
                    String json = reply.body(STR_PI.class).myStr;
                    try {
                        List<List<String>> rows = reply.codec().json().readValue(json, ROWS);
                        return rows == null ? List.<List<String>>of() : rows;
                    } catch (JsonProcessingException e) {
                        throw new IllegalStateException("The server's GenQuery2 reply is not a JSON array of rows", e);
                    }
                })
                // Some servers answer "no rows" with CAT_NO_ROWS_FOUND instead of [].
                .onFailure(e -> e instanceof IrodsException ie && "CAT_NO_ROWS_FOUND".equals(ie.codeName()))
                .recoverWithItem(List.of());
    }

    /**
     * All rows of {@code query}, one page of {@code pageSize} rows at a time ({@code LIMIT n
     * OFFSET k} is appended). {@code runPage} runs one complete query, normally on a pooled
     * connection that is released between pages. A page shorter than {@code pageSize} is the
     * last. Give the query an ORDER BY, or paging may skip or repeat rows.
     * <p>
     * Demand is honoured to the row: the next page is requested only when the subscriber asks
     * for a row after the last of the current page. A query that already holds LIMIT or OFFSET
     * is refused with {@link IllegalArgumentException}.
     */
    public static Multi<List<String>> stream(Function<String, Uni<List<List<String>>>> runPage, String query,
            int pageSize) {
        if (query == null || query.isBlank()) {
            throw new IllegalArgumentException("query must not be blank");
        }
        if (pageSize < 1) {
            throw new IllegalArgumentException("pageSize must be at least 1: " + pageSize);
        }
        if (hasPagingClause(query)) {
            throw new IllegalArgumentException("queryStream pages by itself; the query must not contain LIMIT or OFFSET");
        }
        // One Pager per subscription. repeating().uni() asks "give me the next row" once per
        // row the subscriber requests, never ahead of that.
        return Multi.createFrom().deferred(() -> {
            Pager pager = new Pager(runPage, query, pageSize);
            return Multi.createBy().repeating().uni(pager::nextRow).until(Optional::isEmpty)
                    .filter(Optional::isPresent).map(Optional::get);
        });
    }

    /** Hands out the rows of successive pages one at a time, fetching a page when the last is used up. */
    private static final class Pager {
        private final Function<String, Uni<List<List<String>>>> runPage;
        private final String query;
        private final int pageSize;

        private Iterator<List<String>> page = List.<List<String>>of().iterator();
        private int offset;
        private boolean lastPage;

        Pager(Function<String, Uni<List<List<String>>>> runPage, String query, int pageSize) {
            this.runPage = runPage;
            this.query = query;
            this.pageSize = pageSize;
        }

        /** The next row, or empty at the end. Calls never overlap: each follows the previous one's result. */
        Uni<Optional<List<String>>> nextRow() {
            return Uni.createFrom().deferred(() -> {
                synchronized (this) {
                    if (page.hasNext()) {
                        return Uni.createFrom().item(Optional.of(page.next()));
                    }
                    if (lastPage) {
                        return Uni.createFrom().item(Optional.<List<String>>empty());
                    }
                }
                return runPage.apply(query + " limit " + pageSize + " offset " + offset).map(rows -> {
                    synchronized (this) {
                        offset += rows.size();
                        lastPage = rows.size() < pageSize;
                        page = rows.iterator();
                        return page.hasNext() ? Optional.of(page.next()) : Optional.<List<String>>empty();
                    }
                });
            });
        }
    }
}
