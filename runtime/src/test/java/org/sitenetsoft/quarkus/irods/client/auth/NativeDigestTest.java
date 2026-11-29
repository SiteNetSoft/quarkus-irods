package org.sitenetsoft.quarkus.irods.client.auth;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

/** Vectors computed from irods4j's NativeAuthPlugin.establishContext. */
class NativeDigestTest {

    private static final String CHALLENGE = "0123456789abcdef".repeat(4);

    @Test
    void knownVector() {
        assertThat(NativeDigest.digest(CHALLENGE, "rods", "rods")).isEqualTo("FyEC9j4SQM5mgkgToh/PrA==");
    }

    @Test
    void passwordTruncatedTo50() {
        assertThat(NativeDigest.digest(CHALLENGE, "alice", "x".repeat(60))).isEqualTo("HuaOTfuU4ulYDqmzEOV0jQ==");
    }

    @Test
    void anonymousIgnoresPassword() {
        assertThat(NativeDigest.digest(CHALLENGE, "anonymous", "ignored")).isEqualTo("/jof9Z87ibKtPTPwiYSHSw==");
    }

    @Test
    void zeroBytesReplacedByOne() {
        // The raw MD5 here is 2f26f236001d..., so byte 4 is zero and must be sent as 1.
        assertThat(NativeDigest.digest(CHALLENGE, "u", "pw41")).isEqualTo("LybyNgEdRnUit7MsVigoBg==");
    }

    @Test
    void sessionSignatureIsHexOfFirst16() {
        assertThat(NativeDigest.sessionSignature(CHALLENGE)).isEqualTo("30313233343536373839616263646566");
    }
}
