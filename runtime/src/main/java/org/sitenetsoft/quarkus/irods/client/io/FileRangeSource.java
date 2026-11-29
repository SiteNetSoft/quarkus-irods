package org.sitenetsoft.quarkus.irods.client.io;

import java.nio.file.Path;
import java.util.function.Function;

import org.sitenetsoft.quarkus.irods.client.model.Range;

import io.smallrye.mutiny.Multi;
import io.smallrye.mutiny.Uni;
import io.smallrye.mutiny.vertx.MultiHelper;
import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.file.AsyncFile;
import io.vertx.core.file.OpenOptions;

/**
 * The bundled source for {@code IrodsClient.writeParallel}: serves each {@link Range} from a local
 * file.
 * <p>
 * Every subscription to a range opens the file read-only as its own Vert.x {@link AsyncFile},
 * positioned at the range's offset and limited to its length, and closes it when the range
 * completes, fails or is cancelled. Vert.x opens and reads the file on its worker threads, so no
 * file I/O blocks an event loop. Reads follow demand: the next buffer is read from disk only when
 * the subscriber asks for one.
 */
public final class FileRangeSource {

    /** Bytes per disk read (Vert.x reads 8 KiB by default); the writer coalesces them into chunks. */
    private static final int READ_BUFFER_SIZE = 64 * 1024;

    private FileRangeSource() {
    }

    /** A function giving, for each range, a Multi of exactly that range's bytes of {@code file}. */
    public static Function<Range, Multi<Buffer>> of(Vertx vertx, Path file) {
        String path = file.toString();
        return range -> {
            if (range.offset() < 0 || range.length() < 0) {
                throw new IllegalArgumentException("A range needs offset >= 0 and length >= 0: " + range);
            }
            if (range.length() == 0) {
                return Multi.createFrom().empty();
            }
            return Multi.createFrom().resource(() -> new OpenFile(vertx, path, range),
                    // The adapter pauses the file and reads only as many buffers as are requested.
                    openFile -> openFile.open().onItem().transformToMulti(MultiHelper::toMulti))
                    .withFinalizer(OpenFile::close);
        };
    }

    /**
     * The file handle of one subscription. Like {@link ReplicaSlot}, it keeps the handle the
     * moment the open completes, so {@link #close()} finds it whenever the subscription ends,
     * also if it ends while the open is still running.
     */
    private static final class OpenFile {
        private final Vertx vertx;
        private final String path;
        private final Range range;
        // Guarded by "this".
        private AsyncFile file;
        private boolean closed;

        OpenFile(Vertx vertx, String path, Range range) {
            this.vertx = vertx;
            this.path = path;
            this.range = range;
        }

        Uni<AsyncFile> open() {
            OpenOptions readOnly = new OpenOptions().setRead(true).setWrite(false).setCreate(false);
            return Uni.createFrom().emitter(emitter -> vertx.fileSystem().open(path, readOnly).onComplete(ar -> {
                if (ar.failed()) {
                    emitter.fail(ar.cause());
                    return;
                }
                AsyncFile opened = ar.result();
                boolean keep;
                synchronized (this) {
                    keep = !closed;
                    if (keep) {
                        file = opened;
                    }
                }
                if (!keep) {
                    // The subscription already ended; nobody waits for this file.
                    opened.close();
                    return;
                }
                opened.setReadBufferSize(READ_BUFFER_SIZE);
                opened.setReadPos(range.offset());
                opened.setReadLength(range.length());
                emitter.complete(opened);
            }));
        }

        /** Closes the file if it is open; completes when it is closed. */
        Uni<Void> close() {
            AsyncFile current;
            synchronized (this) {
                closed = true;
                current = file;
                file = null;
            }
            if (current == null) {
                return Uni.createFrom().voidItem();
            }
            return Uni.createFrom().completionStage(() -> current.close().toCompletionStage());
        }
    }
}
