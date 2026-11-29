package org.sitenetsoft.quarkus.irods.client.pool;

import io.vertx.core.Context;
import io.vertx.core.Vertx;
import io.vertx.core.impl.VertxInternal;

/**
 * The one place that uses internal Vert.x API, so a Vert.x upgrade touches only this file.
 */
final class EventLoops {

    private EventLoops() {
    }

    /**
     * A new event-loop context on the next of Vert.x's event loops (round robin). Vert.x 4 has no
     * public API for this: {@code vertx.getOrCreateContext()} returns the caller's context when
     * called from an event loop, so everything created during a request would share that
     * request's context and thread.
     */
    static Context newContext(Vertx vertx) {
        return ((VertxInternal) vertx).createEventLoopContext();
    }
}
