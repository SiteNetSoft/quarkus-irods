package org.sitenetsoft.quarkus.irods.runtime;

import java.time.Duration;
import java.util.List;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;

import org.eclipse.microprofile.health.HealthCheckResponse;
import org.eclipse.microprofile.health.Readiness;
import org.sitenetsoft.quarkus.irods.client.IrodsClient;
import org.sitenetsoft.quarkus.irods.client.connection.ConnectionInfo;
import org.sitenetsoft.quarkus.irods.client.internal.GenQuery2;

import io.smallrye.health.api.AsyncHealthCheck;
import io.smallrye.mutiny.Uni;

/**
 * Readiness check {@code irods}: runs a small catalog query on a pooled connection.
 *
 * <p>It is non-blocking (an {@link AsyncHealthCheck} returning a Uni), so it never blocks the event
 * loop. Any failure (connect, login, timeout, missing zone) is DOWN with the data {@code error}
 * (exception class and message). Only registered when SmallRye Health is present (see IrodsProcessor).
 */
@Readiness
@ApplicationScoped
public class IrodsReadinessCheck implements AsyncHealthCheck {

    static final String NAME = "irods";

    /** How long the probe may take before the check is DOWN. */
    static final Duration TIMEOUT = Duration.ofSeconds(5);

    @Inject
    IrodsClient client;

    @Override
    public Uni<HealthCheckResponse> call() {
        try {
            // The client proxy creates the real client on first use; that throws
            // IllegalStateException for a missing zone, hence the try.
            return client.withConnection(
                    conn -> GenQuery2.execute(conn, "select ZONE_NAME where ZONE_TYPE = 'local'", null))
                    .ifNoItem().after(TIMEOUT).fail()
                    .map(this::up)
                    .onFailure().recoverWithItem(IrodsReadinessCheck::down);
        } catch (RuntimeException e) {
            return Uni.createFrom().item(down(e));
        }
    }

    private HealthCheckResponse up(List<List<String>> rows) {
        String zone = rows.isEmpty() || rows.get(0).isEmpty() ? "unknown" : rows.get(0).get(0);
        // The probe's own connection has logged in by now, so the server info is set.
        ConnectionInfo info = client.serverInfo();
        String server = info == null || info.relVersion() == null ? "unknown" : info.relVersion();
        return HealthCheckResponse.named(NAME).up().withData("zone", zone).withData("server", server).build();
    }

    /**
     * Class name plus message. Only the exception's own message is used (no cause chain, no config),
     * so the password cannot end up here.
     */
    static HealthCheckResponse down(Throwable t) {
        String message = t.getMessage() == null ? "" : ": " + t.getMessage();
        return HealthCheckResponse.named(NAME).down().withData("error", t.getClass().getName() + message).build();
    }
}
