package org.sitenetsoft.quarkus.irods.it;

import java.io.IOException;
import java.io.InputStream;
import java.io.RandomAccessFile;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.eclipse.microprofile.config.inject.ConfigProperty;
import org.sitenetsoft.quarkus.irods.client.BlockingIrodsClient;
import org.sitenetsoft.quarkus.irods.client.IrodsClient;
import org.sitenetsoft.quarkus.irods.client.model.Avu;
import org.sitenetsoft.quarkus.irods.client.model.ChecksumOptions;
import org.sitenetsoft.quarkus.irods.client.model.CopyOptions;
import org.sitenetsoft.quarkus.irods.client.model.GenQuery2Result;
import org.sitenetsoft.quarkus.irods.client.model.IrodsDataObjectStat;
import org.sitenetsoft.quarkus.irods.client.model.IrodsEntity;
import org.sitenetsoft.quarkus.irods.client.model.IrodsEntry;
import org.sitenetsoft.quarkus.irods.client.model.ListOptions;
import org.sitenetsoft.quarkus.irods.client.model.Permission;
import org.sitenetsoft.quarkus.irods.client.model.QueryOptions;
import org.sitenetsoft.quarkus.irods.client.model.Range;
import org.sitenetsoft.quarkus.irods.client.model.ReadOptions;
import org.sitenetsoft.quarkus.irods.client.model.RemoveOptions;
import org.sitenetsoft.quarkus.irods.client.model.RuleOptions;
import org.sitenetsoft.quarkus.irods.client.model.RuleResult;
import org.sitenetsoft.quarkus.irods.client.model.TouchOptions;
import org.sitenetsoft.quarkus.irods.client.model.WriteOptions;
import org.sitenetsoft.quarkus.irods.client.model.WriteResult;

import io.smallrye.mutiny.Multi;
import io.smallrye.mutiny.Uni;
import io.smallrye.mutiny.infrastructure.Infrastructure;
import io.vertx.core.buffer.Buffer;
import jakarta.inject.Inject;
import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.DELETE;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.PUT;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.QueryParam;
import jakarta.ws.rs.core.MediaType;

/**
 * Test scaffolding: one REST endpoint per typed client call, so the JVM and native tests drive every
 * method through CDI injection. Not a real API: it validates nothing beyond what the tests need.
 */
@Path("/irods")
public class IrodsTestResource {

    /** Body of POST /irods/rule. */
    public record RuleRequest(String rule, Map<String, String> inputs, List<String> outputs) {
    }

    /** Metadata attribute, value and unit as JSON. */
    public record AvuBody(String attribute, String value, String unit) {
    }

    @Inject
    IrodsClient client;

    @Inject
    BlockingIrodsClient blocking;

    @ConfigProperty(name = "it.spool-dir")
    String spoolDir;

    // ---- Data objects: blocking client on a worker thread ----------------------------------

    @PUT
    @Path("/objects")
    @Consumes(MediaType.APPLICATION_OCTET_STREAM)
    public WriteResult write(@QueryParam("path") String path, InputStream body) {
        return blocking.write(path, body, WriteOptions.defaults());
    }

    @GET
    @Path("/objects")
    @Produces(MediaType.APPLICATION_OCTET_STREAM)
    public InputStream read(@QueryParam("path") String path) {
        // The stream holds a pooled connection until the framework closes it after the response.
        return blocking.read(path, ReadOptions.defaults());
    }

    /**
     * Spools the body to a file under build/ first (writeParallel needs the size and re-readable
     * ranges), then writes it with the requested number of streams.
     */
    @PUT
    @Path("/objects/parallel")
    @Consumes(MediaType.APPLICATION_OCTET_STREAM)
    public WriteResult writeParallel(@QueryParam("path") String path, @QueryParam("streams") int streams,
            InputStream body) throws IOException {
        java.nio.file.Path dir = java.nio.file.Path.of(spoolDir);
        Files.createDirectories(dir);
        java.nio.file.Path spool = Files.createTempFile(dir, "parallel-", ".bin");
        try {
            Files.copy(body, spool, java.nio.file.StandardCopyOption.REPLACE_EXISTING);
            long size = Files.size(spool);
            return blocking.writeParallel(path, size, range -> fileRange(spool, range), streams,
                    WriteOptions.defaults());
        } finally {
            Files.deleteIfExists(spool);
        }
    }

    private static final int SPOOL_CHUNK = 1024 * 1024;

    /** One byte range of the spool file as 1 MiB buffers, each read on a worker thread. */
    private Multi<Buffer> fileRange(java.nio.file.Path file, Range range) {
        List<Long> offsets = new ArrayList<>();
        for (long o = range.offset(); o < range.offset() + range.length(); o += SPOOL_CHUNK) {
            offsets.add(o);
        }
        long end = range.offset() + range.length();
        return Multi.createFrom().iterable(offsets).onItem().transformToUniAndConcatenate(
                off -> Uni.createFrom().item(() -> readChunk(file, off, (int) Math.min(SPOOL_CHUNK, end - off)))
                        .runSubscriptionOn(Infrastructure.getDefaultWorkerPool()));
    }

    private static Buffer readChunk(java.nio.file.Path file, long offset, int length) {
        try (RandomAccessFile f = new RandomAccessFile(file.toFile(), "r")) {
            byte[] bytes = new byte[length];
            f.seek(offset);
            f.readFully(bytes);
            return Buffer.buffer(bytes);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @DELETE
    @Path("/objects")
    public void remove(@QueryParam("path") String path) {
        blocking.remove(path, new RemoveOptions(true, false));
    }

    @GET
    @Path("/list")
    @Produces(MediaType.APPLICATION_JSON)
    public List<IrodsEntry> list(@QueryParam("path") String path) {
        try (var entries = blocking.list(path, ListOptions.defaults())) {
            return entries.toList();
        }
    }

    // ---- Queries, metadata, ACLs, rules: async client --------------------------------------

    @GET
    @Path("/query")
    @Produces(MediaType.APPLICATION_JSON)
    public Uni<GenQuery2Result> query(@QueryParam("q") String q) {
        return client.query(q, QueryOptions.defaults());
    }

    @POST
    @Path("/metadata")
    @Consumes(MediaType.APPLICATION_JSON)
    public Uni<Void> addMetadata(@QueryParam("path") String path, AvuBody avu) {
        return client.addMetadata(new IrodsEntity.DataObject(path), new Avu(avu.attribute(), avu.value(), avu.unit()));
    }

    @GET
    @Path("/metadata")
    @Produces(MediaType.APPLICATION_JSON)
    public Uni<List<Avu>> metadata(@QueryParam("path") String path) {
        return client.metadata(new IrodsEntity.DataObject(path)).collect().asList();
    }

    @POST
    @Path("/acl")
    public Uni<Void> acl(@QueryParam("path") String path, @QueryParam("user") String user,
            @QueryParam("perm") String perm) {
        return client.setPermission(path, user, null, Permission.valueOf(perm.toUpperCase()), false);
    }

    @POST
    @Path("/rule")
    @Consumes(MediaType.APPLICATION_JSON)
    @Produces(MediaType.APPLICATION_JSON)
    public Uni<RuleResult> rule(RuleRequest req) {
        return client.executeRule(req.rule(), req.inputs() == null ? Map.of() : req.inputs(),
                req.outputs() == null ? List.of() : req.outputs(), RuleOptions.defaults());
    }

    @GET
    @Path("/checksum")
    @Produces(MediaType.TEXT_PLAIN)
    public Uni<String> checksum(@QueryParam("path") String path) {
        return client.checksum(path, ChecksumOptions.defaults());
    }

    @POST
    @Path("/collections")
    public Uni<Void> createCollection(@QueryParam("path") String path) {
        return client.createCollection(path, true);
    }

    @POST
    @Path("/rename")
    public Uni<Void> rename(@QueryParam("from") String from, @QueryParam("to") String to) {
        return client.rename(from, to);
    }

    @POST
    @Path("/copy")
    public Uni<Void> copy(@QueryParam("from") String from, @QueryParam("to") String to) {
        return client.copy(from, to, CopyOptions.defaults());
    }

    @POST
    @Path("/replicate")
    public Uni<Void> replicate(@QueryParam("path") String path, @QueryParam("resc") String resc) {
        return client.replicate(path, resc);
    }

    @POST
    @Path("/touch")
    public Uni<Void> touch(@QueryParam("path") String path) {
        return client.touch(path, TouchOptions.defaults());
    }

    @GET
    @Path("/stat")
    @Produces(MediaType.APPLICATION_JSON)
    public Uni<IrodsDataObjectStat> stat(@QueryParam("path") String path) {
        return client.stat(path);
    }
}
