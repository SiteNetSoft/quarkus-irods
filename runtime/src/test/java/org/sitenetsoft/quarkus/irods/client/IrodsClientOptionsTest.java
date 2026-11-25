package org.sitenetsoft.quarkus.irods.client;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.sitenetsoft.quarkus.irods.client.pool.PoolOptions;

class IrodsClientOptionsTest {

    @Test
    void defaults() {
        IrodsClientOptions o = IrodsClientOptions.builder().zone("tempZone").username("alice").build();

        assertThat(o.host()).isEqualTo("localhost");
        assertThat(o.port()).isEqualTo(1247);
        assertThat(o.proxyUsername()).isEqualTo("alice");
        assertThat(o.proxyZone()).isEqualTo("tempZone");
        assertThat(o.authScheme()).isEqualTo(AuthScheme.NATIVE);
        assertThat(o.authTtlHours()).isZero();
        assertThat(o.allowInsecurePam()).isFalse();
        assertThat(o.allowInsecureIrodsScheme()).isFalse();
        assertThat(o.negotiation()).isEqualTo(Negotiation.REQUIRE);
        assertThat(o.trustOptions()).isNull();
        assertThat(o.keyCertOptions()).isNull();
        assertThat(o.verifyHostname()).isTrue();
        assertThat(o.encryptionAlgorithm()).isEqualTo("AES-256-CBC");
        assertThat(o.encryptionKeySize()).isEqualTo(32);
        assertThat(o.encryptionSaltSize()).isEqualTo(8);
        assertThat(o.encryptionHashRounds()).isEqualTo(16);
        assertThat(o.appName()).isEqualTo("quarkus-irods");
        assertThat(o.tcpNoDelay()).isTrue();
        assertThat(o.connectTimeout()).isEqualTo(Duration.ofSeconds(10));
        assertThat(o.pool()).isEqualTo(PoolOptions.defaults());
        assertThat(o.chunkSize()).isEqualTo(4 * 1024 * 1024);
        assertThat(o.parallelStreams()).isEqualTo(4);
        assertThat(o.defaultResource()).isNull();
    }

    @Test
    void poolDefaults() {
        assertThat(PoolOptions.defaults()).isEqualTo(new PoolOptions(8, Duration.ofSeconds(30),
                Duration.ofMinutes(5), Duration.ofMinutes(30), Duration.ofSeconds(60)));
    }

    @Test
    void explicitProxyIsKept() {
        IrodsClientOptions o = IrodsClientOptions.builder().zone("z").username("alice")
                .proxyUsername("rods").proxyZone("otherZone").build();

        assertThat(o.proxyUsername()).isEqualTo("rods");
        assertThat(o.proxyZone()).isEqualTo("otherZone");
    }

    @Test
    void zoneIsRequired() {
        assertThatThrownBy(() -> IrodsClientOptions.builder().username("alice").build())
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("zone");
        assertThatThrownBy(() -> IrodsClientOptions.builder().zone("  ").build())
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("zone");
    }

    @Test
    void chunkSizeMustBeBetween64KiBAnd32MiB() {
        var b = IrodsClientOptions.builder().zone("z");
        assertThat(b.chunkSize(64 * 1024).build().chunkSize()).isEqualTo(64 * 1024);
        assertThat(b.chunkSize(32 * 1024 * 1024).build().chunkSize()).isEqualTo(32 * 1024 * 1024);
        assertThatThrownBy(() -> b.chunkSize(64 * 1024 - 1).build())
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("chunkSize");
        assertThatThrownBy(() -> b.chunkSize(32 * 1024 * 1024 + 1).build())
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("chunkSize");
    }

    @ParameterizedTest
    @ValueSource(strings = { "host", "negotiation", "authScheme", "encryptionAlgorithm", "connectTimeout", "pool" })
    void requiredFieldsMustNotBeNull(String field) {
        var b = IrodsClientOptions.builder().zone("z").username("alice");
        switch (field) {
            case "host" -> b.host(null);
            case "negotiation" -> b.negotiation(null);
            case "authScheme" -> b.authScheme(null);
            case "encryptionAlgorithm" -> b.encryptionAlgorithm(null);
            case "connectTimeout" -> b.connectTimeout(null);
            case "pool" -> b.pool(null);
            default -> throw new AssertionError(field);
        }

        assertThatThrownBy(b::build).isInstanceOf(IllegalArgumentException.class)
                .hasMessage(field + " must not be null");
    }
}
