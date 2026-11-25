package org.sitenetsoft.quarkus.irods.client.internal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;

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
}
