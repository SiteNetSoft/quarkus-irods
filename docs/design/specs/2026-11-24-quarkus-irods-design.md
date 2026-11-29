# quarkus-irods Design

**Status:** draft, awaiting approval
**Date:** 2026-11-24
**Deliverable:** a Quarkus extension providing a non-blocking iRODS client, published as
`org.sitenetsoft:quarkus-irods` (+ `-deployment`). First of four planned storage connector
extensions (iRODS, Spectra BlackPearl, DRACOON, CTERA).

## Intent

Give a Quarkus application an injectable, configured, reactive iRODS client with the same idiom
as quarkus-topaz: Mutiny `Uni`/`Multi` API, a blocking twin, Dev Service, readiness health
check, native-image support. Today no Quarkus, Quarkiverse, Camel or Camel Quarkus extension
covers iRODS (checked 2026-11-23); the only Java client, irods4j, is blocking
`java.net.Socket` with a busy-spinning pool and no async API.

The user chose a true non-blocking transport on the Vert.x `NetClient` over wrapping irods4j on
worker threads, so the client fits the Vert.x event loop the same way the reactive SQL clients
do, and so a pool with proper parking replaces irods4j's spinning pool.

## Goals

- Non-blocking iRODS wire protocol client on Vert.x: handshake, client-server negotiation,
  mid-stream TLS upgrade, authentication, API request/reply framing.
- Own connection pool with parked waiters (no spinning), acquire timeout, idle eviction, max
  age, liveness probing, and transparent reconnect-plus-reauthenticate.
- Streaming data object read and write with backpressure (`Multi<Buffer>`), plus an explicit
  parallel *write* across pooled connections using iRODS replica tokens. Parallel read is a
  follow-up (my call: it needs a bounded reordering buffer and has less payoff than parallel
  write for the ingest-heavy workloads iRODS sees).
- Collections, data objects, metadata (AVU), GenQuery2 / specific queries, rule execution,
  checksums, ACLs.
- A low-level escape hatch (`request(apiNumber, body, bytes)`) so any iRODS API irods4j can
  reach is reachable here without waiting for a typed method.
- Quarkus integration: `quarkus.irods.*` config, `@Inject IrodsClient` and
  `BlockingIrodsClient`, Dev Service running a real iRODS server, readiness check, Dev UI card,
  native image.

## Non-goals (v1)

- Server-side anything. Reimplementing the iRODS catalog server is out for good.
- Administration APIs (users, groups, zones, resources, tickets, grid configuration). The
  escape hatch covers them until typed methods arrive in a follow-up.
- `pam_interactive` authentication (multi-round prompts need a UI; not a server-app concern).
- The legacy portal / `numThreads` multi-socket parallel transfer protocol. irods4j does not
  implement it either; replica-token parallelism is the modern path.
- Reconnect-address redirection (`Version_PI.reconnAddr/reconnPort`, `ReConnMsg_PI`). Ignored,
  as irods4j does.
- Named clients (`quarkus.irods."name".*`). Programmatic `IrodsClient.create(vertx, options)`
  covers multi-zone apps in v1.
- A `quarkus-tus` `UploadStore` backed by iRODS. Separate project, by the "primitives, not
  destinations" rule.

## Anti-goals

- Copying code from Cyberduck. Cyberduck is GPLv3 and may be read for protocol behaviour
  only. irods4j is BSD-3-Clause and may be read, depended on, and adapted with attribution.
- A convenience method that returns success on an error. Every failure propagates as a typed
  exception carrying the iRODS error code.
- Hidden retries in the low-level API. One call is one request/reply.

## Constraints

- Quarkus `3.40.1`, groupId `org.sitenetsoft`, Gradle (`io.quarkus.extension` plugin) with the
  module layout of `quarkus-tus`: `runtime`, `deployment`, `integration-tests`.
- `release` 21 for published jars (my call: a client library should not require Java 25 of its
  consumers; quarkus-topaz made the same choice), built with Java 25 at
  `/usr/lib/jvm/java-25-openjdk-amd64`. Gradle workers capped at 4, Quarkus test JVMs with
  `-XX:TieredStopAtLevel=1`, native builds with `-J-XX:TieredStopAtLevel=1,--parallelism=8`,
  one heavy job at a time, commit before native builds.
- Containers via rootless Podman: `DOCKER_HOST=unix:///run/user/1000/podman/podman.sock
  TESTCONTAINERS_RYUK_DISABLED=true`.
- Dependency versions from the Quarkus BOM; only irods4j is pinned.
- Package root `org.sitenetsoft.quarkus.irods`; runtime internals in
  `...irods.runtime`; deployment in `...irods.deployment`. Feature name `irods`, config prefix
  `quarkus.irods`, Dev Service label `quarkus-dev-service-irods`.
- iRODS server target: 4.3.2 and newer (irods4j's floor; the replica APIs 20003/20004 need
  4.2.9+). The `irods` auth scheme needs server 5.1+.

## Approaches considered

1. **Thin wrapper over irods4j on worker/virtual threads, Mutiny facade on top.** Smallest,
   fastest to ship. Rejected by the user: not actually non-blocking, and irods4j's pool
   would still have to be replaced.
2. **Own non-blocking transport on Vert.x NetClient, reusing irods4j's message model.**
   Clean-room rewrite of irods4j's socket layer (`Network`, `IRODSApi.rcConnect`, auth
   transport), keeping its ~95 packing-instruction POJOs, Jackson XML codec, obfuscation
   helpers and constants. **Chosen.**
3. **Upstream a non-blocking transport SPI to irods4j.** Only path with no long-lived fork,
   but gated on the iRODS Consortium's roadmap. Recorded as a follow-up: once our transport
   is proven, offer the design upstream.

## Reuse from irods4j (and what we replace)

irods4j `org.irods:irods4j:0.8.0` is a compile dependency, with `log4j-core` excluded
(log4j-api is bridged by Quarkus's `quarkus-logging-log4j2`-free jboss-logmanager; the
deployment module registers nothing for log4j).

| irods4j part | Decision |
|---|---|
| `low_level.protocol.packing_instructions.*` (MsgHeader_PI, StartupPack_PI, CS_NEG_PI, Version_PI, DataObjInp_PI, OpenedDataObjInp_PI, BinBytesBuf_PI, KeyValPair_PI, Genquery2Input_PI, ExecMyRuleInp_PI, MsParamArray_PI, RError_PI, ...) | Reuse as-is. Registered for reflection in native. |
| `low_level.util.*` Jackson serializers, `common.XmlUtil`, `common.JsonUtil`, `common.Obfuscation` | Reuse. One shared `XmlMapper` configured at startup (thread-safe after config). |
| `low_level.api.IRODSErrorCodes`, `IRODSKeywords`, API number constants | Reuse constants. |
| `low_level.network.Network`, `IRODSApi.RcComm`, `rcConnect`, `enableTLS`, all `rc*` methods | Replace with our Vert.x transport. |
| `authentication.*` (AuthManager, AuthPlugin, NativeAuthPlugin, PamPasswordAuthPlugin, IRODSAuthPlugin) | Re-implement the JSON state machines asynchronously. The hashing logic (challenge + password MD5, zero-byte substitution, base64) is small and is reimplemented with reference to irods4j, attributed. |
| `high_level.*` facades, `IRODSConnectionPool`, `high_level.io` streams | Not used. |

Risk accepted: irods4j is 0.x and 0.8.0 changed its auth API. The POJOs are the least
volatile part because they mirror the server's packing instructions. If a release breaks them,
we pin, and if the churn continues we vendor the POJOs under their BSD-3 licence.

## Architecture

Four layers in `runtime`, bottom up.

### 1. Codec: `IrodsFrame`, `FrameEncoder`, `FrameDecoder`

Wire format per message: 4-byte big-endian length of the `MsgHeader_PI` XML, header XML, then
`msgLen` bytes of body XML, `errorLen` bytes of `RError_PI` XML, `bsLen` raw bytes.

- `IrodsFrame(MsgHeader_PI header, Buffer body, Buffer error, Buffer bytes)` is an immutable
  record. `type` is a free string on the encoder because the TLS setup step abuses the header
  (algorithm name as `type`, key/salt/rounds in the length fields).
- `FrameDecoder` is a `Handler<Buffer>` state machine (LENGTH, HEADER, BODY, ERROR, BYTES)
  built on `RecordParser` fixed-size modes. It always drains all sections, fixing irods4j's
  undrained-body edge case.
- Body and error XML are mapped with the shared `XmlMapper` only by the layer above; the codec
  moves bytes.

### 2. Connection: `IrodsConnection`

One `NetSocket`, one Vert.x `Context`, one in-flight request at a time (the protocol has no
message ids and no pipelining). Pending requests queue in a FIFO on the connection; each is a
`Promise<IrodsFrame>` completed when its reply frame arrives. A socket close or decode error
fails the in-flight and all queued promises and marks the connection dead.

Public surface (internal API, also the escape hatch exposed via the client):

```java
Uni<IrodsReply> request(int apiNumber, Object bodyPi, Buffer bytes);   // RODS_API_REQ
Uni<Void> disconnect();                                                // RODS_DISCONNECT
ConnectionInfo info();  // client/proxy user+zone, server relVersion, secure, loggedIn, sessionSignature
```

`IrodsReply` holds `intInfo` (status, fd, or byte count), a typed body accessor
(`<T> T body(Class<T>)`), the parsed `RError_PI` if any, and the `bytes` Buffer. A negative
`intInfo` becomes an `IrodsException` with the numeric code, the symbolic name from
`IRODSErrorCodes`, and `RError_PI` messages, before the Uni completes.

**Connect sequence** (`IrodsConnection.connect(vertx, options)` returns `Uni<IrodsConnection>`):

1. `NetClient.connect(host, port)` with TCP keepalive on, no-delay configurable.
2. Send `RODS_CONNECT` + `StartupPack_PI` (`irodsProt=1`, `relVersion="rods4.3.2"`,
   `apiVersion="d"`, `option = appName + "request_server_negotiation"`, proxy and client
   user/zone).
3. Receive `CS_NEG_PI`; compute the negotiation result from the client policy
   (`REQUIRE | DONT_CARE | REFUSE`, default **REQUIRE** in this extension since the result of
   `DONT_CARE` depends on server config and silently affects whether passwords cross the wire
   in the clear; `REFUSE` must be set explicitly). Reply `RODS_CS_NEG_T` + `CS_NEG_PI`.
   A `CS_NEG_FAILURE` result fails the Uni with a typed error.
4. Receive `Version_PI`; record `relVersion`, `apiVersion`, `cookie`.
5. If TLS negotiated: `NetSocket.upgradeToSsl()` using the Quarkus TLS registry configuration
   named by `quarkus.irods.tls-configuration-name` (default registry config otherwise; hostname
   verification on by default, unlike irods4j), then the two pseudo-header messages: encryption
   settings (`type=AES-256-CBC`, `msgLen=32`, `errorLen=8`, `bsLen=16`) and `SHARED_SECRET`
   with 32 random bytes from `SecureRandom`.
6. Authenticate (below). The connection is handed to the pool only when `loggedIn`.

**Authentication** runs the iRODS 4.3+ plugin framework: JSON contexts exchanged as
`BinBytesBuf_PI` through API `110000`, driven by `next_operation` until `loggedIn`.
Implemented as async state machines, one class per scheme:

- `native`: `auth_client_start` -> `auth_agent_auth_request` (receive 64-byte challenge) ->
  compute digest (challenge padded to 64 + password padded to 50, MD5, zero bytes -> 1,
  base64; `sessionSignature` = hex of first 16 challenge bytes) -> `auth_agent_auth_response`.
  Optional `a_ttl` path via `rcGetLimitedPassword` (API 726) is supported because it is what
  makes pooled reconnects cheap for native auth.
- `pam_password`: requires `secure` unless `quarkus.irods.auth.allow-insecure-pam=true`; one
  `auth_agent_auth_request` with `a_pw`/`a_ttl` yields a time-limited password, then the
  native flow with it. The derived password is kept in memory as the connection's
  re-authentication credential.
- `irods` (server 5.1+): `client_init_auth_with_server` -> `client_prepare_auth_check` ->
  password or session token -> `loggedIn`. The returned `session_token` is kept for reconnects.

Credentials are supplied by an `IrodsCredentials` sealed interface
(`Password`, `SessionToken`) built from config or passed programmatically. A pluggable
`IrodsAuthenticator` SPI (`Uni<IrodsCredentials> credentials()`, a CDI bean) lets an app
supply tokens from elsewhere; the default reads config.

**Credential lifetime (my call).** The authenticator is invoked on every connect and
reconnect, not once. The pool caches the derived short-lived credential (native time-limited
password, PAM-derived password, `irods` session token) and tries it first on reconnect; if the
server rejects it as invalid or expired, the pool discards the cache and calls the
authenticator again for a fresh primary credential. Only when that also fails does the acquire
fail. So `auth.ttl` is safe to use: expiry costs one extra round trip, never an outage.

### 3. Pool: `IrodsPool`

Our own pool, no spinning:

- Bounded by `max-size`; connections created lazily up to the bound, each on its own Vert.x
  context from the shared pool of event loops.
- `acquire()` returns `Uni<PooledConnection>`. When no connection is idle and the bound is
  reached, the waiter is parked in a FIFO of promises with an `acquire-timeout`; timeout fails
  the Uni with `IrodsPoolExhaustedException`. Waiters are served in order on release.
- Release returns the connection to idle. A connection that failed (socket closed, decode
  error, `SYS_` level error) is evicted on release, not returned.
- Idle eviction after `idle-timeout`; max age `max-lifetime`; both run on a Vert.x periodic
  timer. A connection past its age is closed when released, never while in use.
- Liveness: on acquire, if the connection has been idle longer than `validation-interval`, a
  cheap GenQuery2 probe (`select ZONE_NAME where ZONE_TYPE = 'local'`) runs first; failure
  evicts and the acquire transparently takes or creates another connection. One retry.
- Reconnect creates a new connection and re-authenticates with the stored credential
  (native: time-limited password if TTL was requested, else the password; pam: derived
  password; irods: session token). The app never sees a reconnect except as latency.
- `withConnection(Function<IrodsConnection, Uni<T>>)` acquires, runs, releases on completion or
  failure. `withConnections(n, ...)` acquires `n` for parallel transfer or fails if `n` exceeds
  `max-size`.
- Metrics counters (active, idle, waiters, acquisitions, timeouts) exposed through Micrometer
  when `quarkus-micrometer` is present; otherwise no-ops.

### 4. API: `IrodsClient` and `BlockingIrodsClient`

`IrodsClient` is `@ApplicationScoped`, configured from `quarkus.irods.*`, and also creatable
programmatically with `IrodsClient.create(Vertx, IrodsClientOptions)`. Every method acquires a
pooled connection per call unless noted. Mutiny throughout.

```java
// Data objects
Uni<IrodsDataObjectStat> stat(String logicalPath);
Multi<Buffer> read(String logicalPath, ReadOptions opts);                 // one connection, chunked rcDataObjRead
Uni<WriteResult> write(String logicalPath, Multi<Buffer> data, WriteOptions opts);          // always one stream
Uni<WriteResult> writeParallel(String logicalPath, long size, Function<Range, Multi<Buffer>> source, int streams, WriteOptions opts);
//   explicit opt-in: a one-shot Multi cannot be split into ranges without spooling, so write() never
//   switches to parallel on its own (my call). A File-backed Function<Range, Multi<Buffer>> is bundled.
Uni<Void> remove(String logicalPath, RemoveOptions opts);                 // rcDataObjUnlink 615
Uni<Void> rename(String from, String to);                                 // rcDataObjRename 627
Uni<Void> copy(String from, String to, CopyOptions opts);                 // rcDataObjCopy 696
Uni<String> checksum(String logicalPath, ChecksumOptions opts);           // rcDataObjChksum 629
Uni<Void> replicate(String logicalPath, String resource);                 // rcDataObjRepl 695
Uni<Void> touch(String logicalPath, TouchOptions opts);                   // rcTouch 20007

// Low-level streams for apps that manage descriptors themselves
Uni<IrodsDataObjectStream> open(String logicalPath, OpenMode mode, OpenOptions opts);  // rcReplicaOpen 20003
//   stream.read(len), write(Buffer), seek(offset, whence), close(CloseOptions), replicaToken(), replicaNumber()

// Collections
Uni<Void> createCollection(String path, boolean recursive);              // rcCollCreate 681
Multi<IrodsEntry> list(String collection, ListOptions opts);              // GenQuery2 paged
Uni<Void> removeCollection(String path, RemoveOptions opts);             // rcRmColl 679
Uni<Boolean> exists(String path);  Uni<IrodsObjectType> typeOf(String path);

// Metadata
Uni<Void> addMetadata(IrodsEntity target, Avu avu);  removeMetadata; setMetadata;   // rcModAVUMetadata 706
Uni<Void> atomicMetadata(IrodsEntity target, List<AvuOperation> ops);              // 20002
Multi<Avu> metadata(IrodsEntity target);                                           // GenQuery2

// ACL
Uni<Void> setPermission(String path, String user, String zone, Permission p, boolean recursive); // 707
Uni<Void> atomicAcl(String path, List<AclOperation> ops);                                       // 20005

// Queries and rules
Uni<GenQuery2Result> query(String genquery2, QueryOptions opts);         // 10221, JSON rows -> List<List<String>>
Multi<List<String>> queryStream(String genquery2, QueryOptions opts);    // auto-paging with OFFSET/LIMIT
Uni<SpecificQueryResult> specificQuery(String alias, List<String> args); // 722
Uni<RuleResult> executeRule(String ruleText, Map<String, String> inputs, List<String> outputs, RuleOptions opts); // 625

// Escape hatch
<T> Uni<T> withConnection(Function<IrodsConnection, Uni<T>> fn);
```

`BlockingIrodsClient` mirrors every `Uni` method with a direct return and every `Multi` with
an `InputStream` / `Iterable`, implemented by `await()` on a worker thread, as in quarkus-topaz.
Both are injectable.

**Streaming semantics.** `read` opens the replica, issues `rcDataObjRead` of `chunk-size`
repeatedly honouring downstream demand, closes on completion or cancellation. `write` opens
with `O_WRONLY|O_CREAT|O_TRUNC` (or append), pipes `rcDataObjWrite` per upstream Buffer
coalesced to `chunk-size`, closes with `update_size=true, update_status=true`.
`writeParallel` opens once to obtain the replica token, then acquires `streams - 1` more
connections that open the same replica with `REPLICA_TOKEN` and write disjoint ranges after
`rcDataObjLseek`; secondary streams close with `update_size=false, update_status=false`, the
primary closes last with both true. The default stream count comes from config; `streams`
is capped at `pool.max-size - 1` and a request above the cap is a typed error, not a silent
clamp.

**Errors.** `IrodsException` (runtime) with `int code()`, `String codeName()`,
`List<String> serverMessages()`. Subtypes for the common cases:
`IrodsAuthenticationException` (CAT_INVALID_AUTHENTICATION and friends),
`IrodsNotFoundException` (CAT_NO_ROWS_FOUND, OBJ_PATH_DOES_NOT_EXIST, ...),
`IrodsPermissionException` (CAT_NO_ACCESS_PERMISSION), `IrodsConnectionException`
(socket, negotiation, TLS), `IrodsPoolExhaustedException`. Mapping table lives in one class.

## Quarkus integration

**Configuration** (`quarkus.irods.*`, runtime phase unless noted):

| Key | Default | Notes |
|---|---|---|
| `host`, `port` | `localhost`, `1247` | |
| `zone` | required | Client zone. |
| `username`, `password` | | Password required for `native`/`pam_password`/`irods` unless an `IrodsAuthenticator` bean or `session-token` is provided. |
| `proxy-username`, `proxy-zone` | = client | |
| `auth-scheme` | `native` | `native`, `pam_password`, `irods`. |
| `auth.ttl` | `0` | Hours; requests a time-limited password (native) / `a_ttl` (pam). |
| `auth.allow-insecure-pam` | `false` | |
| `negotiation` | `require` | `require`, `dont-care`, `refuse`. |
| `tls-configuration-name` | | Quarkus TLS registry entry. |
| `encryption.algorithm/key-size/salt-size/hash-rounds` | `AES-256-CBC`/`32`/`8`/`16` | Sent after TLS upgrade. |
| `app-name` | `quarkus-irods` | Prefix of the startup option string. |
| `pool.max-size` | `8` | |
| `pool.acquire-timeout` | `30s` | |
| `pool.idle-timeout` | `5m` | |
| `pool.max-lifetime` | `30m` | |
| `pool.validation-interval` | `60s` | |
| `transfer.chunk-size` | `4MB` | Per read/write request. |
| `transfer.parallel-streams` | `4` | Default for `writeParallel`; capped by `pool.max-size - 1`. |
| `default-resource` | | `DEF_RESC_NAME` (`defRescName`) keyword on create (`write`, `writeParallel`, `copy`, `open` in a create mode) when the call names no resource. Changed from `RESC_NAME` in the final review (I1): for a create the server treats `rescName`/`destRescName` as a target (an overwrite would add a replica there) and `defRescName` as the default, which is what the icommands send for `irods_default_resource`. |
| `devservices.*` | | Build-time: `enabled`, `image-name`, `port`, `zone`, `username`, `password`, `shared`, `service-name`. |
| `health.enabled` | `true` | Build-time. |

**Dev Services.** When no `host` is configured in dev/test, start an iRODS server container
and inject host, port, zone, username, password, **and `negotiation=refuse`** (my call: stock
iRODS images ship without a certificate, so with the client default of `require` every test
would fail negotiation; the override is logged at startup as a dev-only downgrade, exactly as
other Quarkus Dev Services run their servers without TLS). A `devservices.tls=true` option
generates a self-signed certificate, mounts it into the container's server config, and
registers it in the Quarkus TLS registry so the TLS upgrade and `pam_password` can be
exercised against a real server; it is a stretch item in the plan, not a blocker for v1.

Server versions (my call): the Dev Service defaults to the latest iRODS 5.x image, so
`native` and the `irods` scheme are tested for real. A second CI job runs the integration
suite against a 4.3.x image to hold the compatibility floor; the `irods` scheme tests skip
there. One Dev Service image is configurable via `devservices.image-name`, not two. The image and its readiness signal are a
plan-time task: irods4j's own tests run a container via Testcontainers, and the iRODS
Consortium publishes images; the plan picks one, pins its tag, and records how long first boot
takes (iRODS catalog setup can take tens of seconds, so the readiness wait must be the
`RODS_CONNECT` handshake succeeding, not just the port opening). Follows the quarkus-topaz Dev
Service shape: shared container via label, scratch files under the build directory.

**Health.** Readiness check `irods` that acquires a connection and runs the GenQuery2 probe,
with a timeout; registered when `quarkus-smallrye-health` is present.

**Dev UI.** One card: zone, server version, negotiation result, pool counters.

**Native image.** Deployment step registers for reflection all classes in
`org.irods.irods4j.low_level.protocol.packing_instructions` and
`org.irods.irods4j.low_level.util`, plus our own JSON contexts; Jackson XML needs the
`woodstox` service files as resources. The `XmlMapper` is a per-client instance built in
`IrodsClient.create`, not a static, so it carries no build-time state.

**Runs without Quarkus (my call).** Everything under `...irods.client` (codec, connection,
pool, `IrodsClient`, options, exceptions) depends only on Vert.x core and Mutiny, so
`IrodsClient.create(Vertx, IrodsClientOptions)` works in a plain Vert.x application and in
unit tests. The `@Recorder`, config mapping, CDI producers, health check and Dev UI live in
`...irods.runtime` and only translate config into options. This is what makes the codec and
pool unit tests cheap and keeps a later upstream offer to irods4j possible. Native integration test proves connect, auth, write, read,
query.

**Tracing.** Follow-up. The connection layer has one place to add a span per request.

## Testing

- **Codec and connection unit tests, no Quarkus:** a scripted fake iRODS server on a Vert.x
  `NetServer` speaks frames byte-for-byte. Tests cover framing (including zero-length sections,
  split and coalesced TCP reads), negotiation matrix, TLS upgrade with a self-signed cert,
  each auth scheme's happy and failure path, error frames with `RError_PI`, connection loss
  mid-request, and the "body present but no target class" drain.
- **Pool unit tests:** parked waiters served FIFO, acquire timeout, eviction on failure, idle
  and max-age reaping, validation probe, reconnect-with-reauth, fairness under contention.
- **Integration tests (`@QuarkusTest`) against the Dev Service:** every typed API method
  against a real server; streaming write then read, byte-for-byte, single-stream and
  `writeParallel` with several streams; cancellation mid-read closes the descriptor; GenQuery2 paging; rule
  execution output; metadata and ACL round trips; `pam_password` skipped unless the image
  supports PAM; `irods` scheme only when the image is 5.1+.
- **Native (`@QuarkusIntegrationTest`):** the subset above that proves reflection registration.
- **Interop smoke:** one test opens a data object written by irods4j (blocking, on a worker)
  and reads it with our client, and the reverse, to catch framing drift between the two.

## Documentation

Antora module as in quarkus-tus: `index.adoc` (install, minimal config, first read/write),
`configuration.adoc` (generated reference), `authentication.adoc` (schemes, TLS, negotiation),
`transfers.adoc` (streaming, parallel, chunk sizing), `queries-and-rules.adoc`,
`dev-services.adoc`, `health-and-dev-ui.adoc`, `native.adoc`, `low-level.adoc` (escape hatch
and frame format), `releasing.adoc`.

## Left to the builder

- Exact Vert.x `RecordParser` vs hand-rolled parser choice for the decoder.
- Internal class names below the public API listed above.
- Which iRODS container image and tag the Dev Service uses, and its readiness check.
- GenQuery2 paging strategy details (page size, OFFSET vs keyset).
- Whether `BlockingIrodsClient` streams use `Multi.toIterable` or a piped `InputStream`.
- Micrometer meter names, following Quarkus client-pool conventions.

## Follow-ups (recorded, out of scope)

- Admin and ticket APIs as typed methods.
- Parallel read (`readParallel`) with a bounded reordering buffer.
- Named clients.
- OpenTelemetry spans per request.
- `pam_interactive`.
- Propose the transport design upstream to irods4j.
- quarkus-tus `UploadStore` on iRODS, as its own project.
- Next extensions in order: Spectra BlackPearl (ds3-sdk, Apache HttpClient 4), DRACOON
  (OpenAPI-generated REST client plus dracoon-crypto-sdk), CTERA (hand-written WebDAV plus
  ServicesPortal REST; no SDK exists).
