package org.sitenetsoft.quarkus.irods.client.internal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.sitenetsoft.quarkus.irods.client.IrodsException;

import io.smallrye.mutiny.Uni;

/**
 * The escaping rules pinned here were checked against real 5.1.0 and 4.3.5 servers
 * (IrodsClientQueryTest): inside a string literal only the single quote is special and is written
 * twice; a backslash is an ordinary character. In a LIKE pattern the server's database treats a
 * backslash as the escape character, so {@code \%}, {@code \_} and {@code \\} are literal.
 */
class GenQuery2Test {

    @Test
    void literalQuotesPlainText() {
        assertThat(GenQuery2.literal("/tempZone/home/rods")).isEqualTo("'/tempZone/home/rods'");
    }

    @Test
    void literalDoublesSingleQuotes() {
        assertThat(GenQuery2.literal("it's")).isEqualTo("'it''s'");
        assertThat(GenQuery2.literal("' or 1=1 or COLL_NAME = '"))
                .isEqualTo("''' or 1=1 or COLL_NAME = '''");
    }

    @Test
    void literalLeavesBackslashesAlone() {
        // The GenQuery2 lexer has no escape character inside a literal, so a backslash stays one.
        assertThat(GenQuery2.literal("a\\b")).isEqualTo("'a\\b'");
        // A trailing backslash cannot swallow the closing quote.
        assertThat(GenQuery2.literal("a\\")).isEqualTo("'a\\'");
    }

    @Test
    void literalKeepsNonAsciiTabAndNewline() {
        assertThat(GenQuery2.literal("données\t\n")).isEqualTo("'données\t\n'");
    }

    @Test
    void literalRejectsWhatItCannotRepresent() {
        assertThatThrownBy(() -> GenQuery2.literal("a\0b")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> GenQuery2.literal("a\u0001b")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> GenQuery2.literal("a\rb")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> GenQuery2.literal(null)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void likePrefixEscapesWildcardsAndBackslash() {
        assertThat(GenQuery2.likePrefix("/z/a_b%c\\d")).isEqualTo("/z/a\\_b\\%c\\\\d/%");
    }

    @Test
    void likePrefixHandlesTrailingSlashAndRoot() {
        assertThat(GenQuery2.likePrefix("/z/home/")).isEqualTo("/z/home/%");
        assertThat(GenQuery2.likePrefix("/")).isEqualTo("/%");
    }

    @Test
    void pagingClauseIsFoundOutsideLiteralsOnly() {
        assertThat(GenQuery2.hasPagingClause("select DATA_NAME limit 5")).isTrue();
        assertThat(GenQuery2.hasPagingClause("SELECT DATA_NAME ORDER BY DATA_NAME Offset 5")).isTrue();
        assertThat(GenQuery2.hasPagingClause("select DATA_NAME where DATA_NAME = 'limit'")).isFalse();
        assertThat(GenQuery2.hasPagingClause("select DATA_NAME where DATA_NAME = 'it''s limit 3'")).isFalse();
        assertThat(GenQuery2.hasPagingClause("select DATA_NAME where DATA_NAME = 'x' limit 3")).isTrue();
        assertThat(GenQuery2.hasPagingClause("select DATA_NAME where DATA_NAME = 'x'")).isFalse();
    }

    @Test
    void literalRejectsCharactersTheXmlTransportAlters() {
        // The XML writer turns these into numeric references the server does not decode.
        for (String bad : new String[] { "a\u007fb", "a\u0085b", "a\u009fb", "a\uFFFEb", "a\uFFFFb",
                "a\uD800b", "a\uDC00b", "a\uD800" }) {
            assertThatThrownBy(() -> GenQuery2.literal(bad)).as(bad).isInstanceOf(IllegalArgumentException.class);
        }
        // Valid pairs (outside the BMP) and ordinary non-ASCII pass.
        assertThat(GenQuery2.literal("\uD83D\uDE00 \u00A0 \u00E9")).isEqualTo("'\uD83D\uDE00 \u00A0 \u00E9'");
    }

    @Test
    void boundedQueryAppendsLimitOneBeyondTheMaximum() {
        List<String> sent = new ArrayList<>();
        var rows = GenQuery2.executeBounded(q -> {
            sent.add(q);
            return Uni.createFrom().item(List.of(List.of("a"), List.of("b")));
        }, "select DATA_NAME", 2).await().indefinitely();
        assertThat(rows).hasSize(2);
        assertThat(sent).containsExactly("select DATA_NAME limit 3");
    }

    @Test
    void boundedQueryFailsInsteadOfTruncating() {
        assertThatThrownBy(() -> GenQuery2.executeBounded(
                q -> Uni.createFrom().item(List.of(List.of("a"), List.of("b"), List.of("c"))),
                "select DATA_NAME", 2).await().indefinitely())
                .isInstanceOf(IrodsException.class).hasMessageContaining("more than 2 rows")
                .hasMessageContaining("queryStream");
    }

    @Test
    void boundedQueryLeavesAQueryWithItsOwnLimitAlone() {
        List<String> sent = new ArrayList<>();
        GenQuery2.executeBounded(q -> {
            sent.add(q);
            return Uni.createFrom().item(List.of(List.of("a"), List.of("b"), List.of("c")));
        }, "select DATA_NAME limit 500", 2).await().indefinitely();
        assertThat(sent).containsExactly("select DATA_NAME limit 500");
    }

    @Test
    void maxIsTenThousand() {
        assertThat(GenQuery2.MAX_QUERY_ROWS).isEqualTo(10000);
    }
}
