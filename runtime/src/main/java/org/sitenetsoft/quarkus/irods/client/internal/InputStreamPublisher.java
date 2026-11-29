package org.sitenetsoft.quarkus.irods.client.internal;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.util.concurrent.Flow;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

import io.vertx.core.buffer.Buffer;

/**
 * Feeds an {@link InputStream} into a reactive pipeline, reading only on the thread that calls
 * {@link #pump}, and only when the subscriber has asked for another chunk.
 * <p>
 * A normal Mutiny generator would read inside {@code request(n)}, which runs on the Vert.x
 * thread of the iRODS connection: a blocking read there would stall an event loop. So the
 * blocking side is inverted. The subscriber's {@code request(n)} only adds to a demand counter
 * and wakes the pump; the pump (the caller's own thread, which is blocked waiting for the write
 * anyway) reads one chunk per unit of demand and hands it to {@code onNext}.
 * <p>
 * Subscribers may arrive late (the write first acquires a connection), so the pump waits for one.
 */
public final class InputStreamPublisher implements Flow.Publisher<Buffer> {

    private final InputStream in;
    private final int chunkSize;
    private final ReentrantLock lock = new ReentrantLock();
    private final Condition changed = lock.newCondition();
    private Flow.Subscriber<? super Buffer> subscriber;
    private long demand;
    private boolean stopped;

    public InputStreamPublisher(InputStream in, int chunkSize) {
        this.in = in;
        this.chunkSize = chunkSize;
    }

    @Override
    public void subscribe(Flow.Subscriber<? super Buffer> s) {
        lock.lock();
        try {
            if (subscriber != null || stopped) {
                // One subscriber only: the stream cannot be replayed.
                s.onSubscribe(new Flow.Subscription() {
                    public void request(long n) {
                    }

                    public void cancel() {
                    }
                });
                s.onError(new IllegalStateException("InputStream can be consumed only once"));
                return;
            }
            subscriber = s;
        } finally {
            lock.unlock();
        }
        s.onSubscribe(new Flow.Subscription() {
            @Override
            public void request(long n) {
                lock.lock();
                try {
                    // Saturating add: Long.MAX_VALUE means "unbounded".
                    demand = demand + n < 0 ? Long.MAX_VALUE : demand + n;
                    changed.signalAll();
                } finally {
                    lock.unlock();
                }
            }

            @Override
            public void cancel() {
                stop();
            }
        });
    }

    /** Ends the pump: the subscriber cancelled, or the write finished (or failed) on its own. */
    public void stop() {
        lock.lock();
        try {
            stopped = true;
            changed.signalAll();
        } finally {
            lock.unlock();
        }
    }

    /**
     * Reads the stream to its end on the calling thread, one chunk per unit of demand, then
     * completes the subscriber. Returns early if the subscriber cancels or {@link #stop} is called.
     * A read failure is signalled to the subscriber as {@link UncheckedIOException}, which fails
     * the write (the write then drops its connection, ruling R10).
     */
    public void pump() {
        while (true) {
            Flow.Subscriber<? super Buffer> s;
            lock.lock();
            try {
                while (!stopped && (subscriber == null || demand == 0)) {
                    try {
                        changed.await();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        fail(new UncheckedIOException(new java.io.InterruptedIOException("interrupted while writing")));
                        return;
                    }
                }
                if (stopped) {
                    return;
                }
                if (demand != Long.MAX_VALUE) {
                    demand--;
                }
                s = subscriber;
            } finally {
                lock.unlock();
            }
            byte[] chunk;
            try {
                // readNBytes fills the whole chunk unless the stream ends, so pieces are chunkSize.
                chunk = in.readNBytes(chunkSize);
            } catch (IOException e) {
                fail(new UncheckedIOException(e));
                return;
            }
            if (chunk.length == 0) {
                stop();
                s.onComplete();
                return;
            }
            s.onNext(Buffer.buffer(chunk));
        }
    }

    private void fail(Throwable t) {
        Flow.Subscriber<? super Buffer> s;
        lock.lock();
        try {
            s = stopped ? null : subscriber;
            stopped = true;
        } finally {
            lock.unlock();
        }
        if (s != null) {
            s.onError(t);
        }
    }
}
