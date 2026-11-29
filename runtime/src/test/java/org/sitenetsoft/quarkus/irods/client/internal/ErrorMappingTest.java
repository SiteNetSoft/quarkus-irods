package org.sitenetsoft.quarkus.irods.client.internal;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.sitenetsoft.quarkus.irods.client.IrodsAuthenticationException;
import org.sitenetsoft.quarkus.irods.client.IrodsConnectionException;
import org.sitenetsoft.quarkus.irods.client.IrodsException;
import org.sitenetsoft.quarkus.irods.client.IrodsNotFoundException;
import org.sitenetsoft.quarkus.irods.client.IrodsPermissionException;

class ErrorMappingTest {

    @Test
    void noRowsFoundIsNotFound() {
        IrodsException e = ErrorMapping.toException(-808000, null);
        assertThat(e).isInstanceOf(IrodsNotFoundException.class);
        assertThat(e.codeName()).isEqualTo("CAT_NO_ROWS_FOUND");
        assertThat(e.code()).isEqualTo(-808000);
    }

    @Test
    void noAccessIsPermission() {
        assertThat(ErrorMapping.toException(-818000, null)).isInstanceOf(IrodsPermissionException.class);
    }

    @Test
    void authenticationCodes() {
        for (int code : new int[] { -826000, -827000, -840000, -993000 }) {
            assertThat(ErrorMapping.toException(code, null)).as("code %d", code)
                    .isInstanceOf(IrodsAuthenticationException.class);
        }
    }

    @Test
    void authenticationErrorIsAuthentication() {
        // iRODS 5.1 refuses a bad irods-scheme password or session token with AUTHENTICATION_ERROR.
        IrodsException e = ErrorMapping.toException(-178000, null);
        assertThat(e).isInstanceOf(IrodsAuthenticationException.class);
        assertThat(e.codeName()).isEqualTo("AUTHENTICATION_ERROR");
    }

    @Test
    void notFoundCodes() {
        for (int code : new int[] { -358000, -310000, -814000, -817000 }) {
            assertThat(ErrorMapping.toException(code, null)).as("code %d", code)
                    .isInstanceOf(IrodsNotFoundException.class);
        }
    }

    @Test
    void subErrnoKeepsFullCodeAndResolvesBaseName() {
        IrodsException e = ErrorMapping.toException(-818002, null);
        assertThat(e).isInstanceOf(IrodsPermissionException.class);
        assertThat(e.codeName()).isEqualTo("CAT_NO_ACCESS_PERMISSION");
        assertThat(e.code()).isEqualTo(-818002);
    }

    @Test
    void unknownCodeIsPlainIrodsException() {
        IrodsException e = ErrorMapping.toException(-999999000, null);
        assertThat(e.getClass()).isEqualTo(IrodsException.class);
        assertThat(e.codeName()).isEqualTo("UNKNOWN");
    }

    @Test
    void framingCodesAreFatalInReply() {
        assertThat(ErrorMapping.isFatalInReply(-4000)).isTrue();
        assertThat(ErrorMapping.isFatalInReply(-5000)).isTrue();
        assertThat(ErrorMapping.isFatalInReply(-6000)).isTrue();
        assertThat(ErrorMapping.isFatalInReply(-11000)).isTrue();
        assertThat(ErrorMapping.isFatalInReply(-91000)).isTrue();
        assertThat(ErrorMapping.toException(-91000, null)).isInstanceOf(IrodsConnectionException.class);
        assertThat(ErrorMapping.toException(-4000, null)).isInstanceOf(IrodsConnectionException.class);
        // Codes a rule can choose with fail(N), or that other server failures report: not fatal.
        for (int code : new int[] { -1000, -116000, -161000, -808000 }) {
            assertThat(ErrorMapping.isFatalInReply(code)).as("code %d", code).isFalse();
            assertThat(ErrorMapping.toException(code, null)).as("code %d", code)
                    .isNotInstanceOf(IrodsConnectionException.class);
        }
    }
}
