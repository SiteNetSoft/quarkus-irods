package org.sitenetsoft.quarkus.irods.client.connection;

import org.sitenetsoft.quarkus.irods.client.codec.PiCodec;

import io.vertx.core.Context;
import io.vertx.core.net.NetSocket;

/**
 * Test-only bridge to the package-private {@link IrodsConnection} constructor, so fixtures in
 * other packages (FakeIrodsServer) can open a connection without widening production visibility.
 */
public final class ConnectionTestAccess {

    private ConnectionTestAccess() {
    }

    /** Must be called on {@code context}, the context the socket belongs to. */
    public static IrodsConnection newConnection(NetSocket socket, Context context, PiCodec codec) {
        return new IrodsConnection(socket, context, codec);
    }
}
