package org.sitenetsoft.quarkus.irods.client.internal;

import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayDeque;
import java.util.concurrent.Flow;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

import io.smallrye.mutiny.Multi;
import io.vertx.core.buffer.Buffer;

/**
 * Presents a {@code Multi<Buffer>} as a blocking {@link InputStream}, with real backpressure.
 * <p>
 * At most {@link #CAPACITY} chunks are ever requested ahead of the reader: two are requested on
 * subscribe, and one more each time the reader takes a chunk off the queue. The producer side
 * ({@code onNext}, on a Vert.x thread) therefore never needs to wait for room, it only adds to
 * the queue, so it can never block an event loop. Only the reading thread waits.
 * <p>
 * {@link #close} cancels the subscription; for {@code IrodsClient.read} that closes the replica
 * and releases the connection.
 */
public final class MultiInputStream extends InputStream {

    /** Chunks held ahead of the reader. */
    static final int CAPACITY = 2;

    private final ReentrantLock lock = new ReentrantLock();
    private final Condition changed = lock.newCondition();
    private final ArrayDeque<Buffer> queue = new ArrayDeque<>();
    private volatile Flow.Subscription subscription;
    private boolean done;
    private Throwable failure;
    private boolean closed;
    // The chunk being consumed; touched only by the reading thread.
    private byte[] current = new byte[0];
    private int position;

    public MultiInputStream(Multi<Buffer> source) {
        source.subscribe().withSubscriber(new Flow.Subscriber<Buffer>() {
            @Override
            public void onSubscribe(Flow.Subscription s) {
                lock.lock();
                try {
                    if (closed) {
                        s.cancel();
                        return;
                    }
                    subscription = s;
                } finally {
                    lock.unlock();
                }
                s.request(CAPACITY);
            }

            @Override
            public void onNext(Buffer item) {
                lock.lock();
                try {
                    // After close the upstream may still deliver items already in flight.
                    if (!closed) {
                        queue.add(item);
                        changed.signalAll();
                    }
                } finally {
                    lock.unlock();
                }
            }

            @Override
            public void onError(Throwable t) {
                finish(t);
            }

            @Override
            public void onComplete() {
                finish(null);
            }
        });
    }

    private void finish(Throwable t) {
        lock.lock();
        try {
            done = true;
            failure = t;
            changed.signalAll();
        } finally {
            lock.unlock();
        }
    }

    /** Makes {@code current} hold unread bytes; false at end of stream. */
    private boolean fill() throws IOException {
        Buffer next;
        lock.lock();
        try {
            while (true) {
                if (closed) {
                    throw new IOException("stream is closed");
                }
                next = queue.poll();
                if (next != null) {
                    break;
                }
                // Queued chunks are delivered before a failure or the end is reported.
                if (done) {
                    if (failure != null) {
                        throw new IOException(failure.getMessage(), failure);
                    }
                    return false;
                }
                try {
                    changed.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new java.io.InterruptedIOException("interrupted while waiting for data");
                }
            }
        } finally {
            lock.unlock();
        }
        // A slot is free again: ask for exactly one more chunk.
        subscription.request(1);
        current = next.getBytes();
        position = 0;
        return true;
    }

    @Override
    public int read() throws IOException {
        while (position >= current.length) {
            if (!fill()) {
                return -1;
            }
        }
        return current[position++] & 0xff;
    }

    @Override
    public int read(byte[] b, int off, int len) throws IOException {
        java.util.Objects.checkFromIndexSize(off, len, b.length);
        if (len == 0) {
            return 0;
        }
        while (position >= current.length) {
            if (!fill()) {
                return -1;
            }
        }
        int n = Math.min(len, current.length - position);
        System.arraycopy(current, position, b, off, n);
        position += n;
        return n;
    }

    @Override
    public void close() {
        Flow.Subscription s;
        lock.lock();
        try {
            if (closed) {
                return;
            }
            closed = true;
            queue.clear();
            s = subscription;
            changed.signalAll();
        } finally {
            lock.unlock();
        }
        if (s != null) {
            s.cancel();
        }
    }
}
