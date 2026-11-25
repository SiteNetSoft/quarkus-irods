# quarkus-irods Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Ship `org.sitenetsoft:quarkus-irods`, a Quarkus extension with a truly non-blocking iRODS client on Vert.x, its own parking connection pool, a Mutiny API with a blocking twin, a Dev Service, health, Dev UI and native support.

**Architecture:** Four layers in `runtime`, all under `org.sitenetsoft.quarkus.irods.client` and free of Quarkus: frame codec, single-connection request/reply with handshake and auth, parking pool, typed `IrodsClient` API. irods4j supplies only the packing-instruction POJOs, its configured Jackson `XmlMapper`, error-code and keyword constants. A thin `...irods.runtime` layer turns `quarkus.irods.*` config into client options. `deployment` adds the Dev Service, health, Dev UI and native registration.

**Tech Stack:** Java (release 21, built on JDK 25), Quarkus 3.40.1, Gradle 9.8.0 with `io.quarkus.extension`, Vert.x core `NetClient`, Mutiny, irods4j 0.8.0, Testcontainers on rootless Podman, JUnit 5.

**Spec:** `docs/design/specs/2026-11-24-quarkus-irods-design.md`

## Global Constraints

- Quarkus `3.40.1` from `gradle.properties`, as in quarkus-tus. Versions come from the Quarkus BOM. Only `org.irods:irods4j:0.8.0` is pinned, with `org.apache.logging.log4j:log4j-core` excluded.
- GroupId `org.sitenetsoft`, version `0.1.0-SNAPSHOT`. Artifacts `quarkus-irods` and `quarkus-irods-deployment`. Apache-2.0 LICENSE plus a NOTICE crediting irods4j (BSD-3-Clause).
- Every compile task sets `options.release = 21`. Every Gradle command runs with `JAVA_HOME=/usr/lib/jvm/java-25-openjdk-amd64`.
- `gradle.properties` keeps `org.gradle.workers.max=4`. All `Test` tasks set `jvmArgs '-XX:TieredStopAtLevel=1'` and `maxParallelForks = 1`.
- Container commands and tests run with `DOCKER_HOST=unix:///run/user/1000/podman/podman.sock TESTCONTAINERS_RYUK_DISABLED=true`. `docker` is not installed locally. Use `podman build --format docker` so `HEALTHCHECK` survives.
- Native builds always pass `-Dquarkus.native.additional-build-args=-J-XX:TieredStopAtLevel=1,--parallelism=8`. Commit before any native build. Run one heavy job at a time.
- Scratch files go under `build/`, never `/tmp`.
- Packages: public client `org.sitenetsoft.quarkus.irods.client` (+ `.model`, `.connection`), internals `.client.codec`, `.client.auth`, `.client.pool`, `.client.io`, `.client.internal`. Quarkus glue in `org.sitenetsoft.quarkus.irods.runtime`, deployment in `org.sitenetsoft.quarkus.irods.deployment`. No class under `.client` imports `io.quarkus.*`.
- Feature name `irods`, config prefix `quarkus.irods`, Dev Service label `quarkus-dev-service-irods`.
- Clean room: never read or copy Cyberduck code. Code adapted from irods4j carries a header comment `Adapted from irods4j <file> (BSD-3-Clause)`.
- Fail closed. No method returns success on an error. Low-level calls never retry.
- Commit messages follow Conventional Commits and carry no AI attribution trailers.
- Dev images: `ghcr.io/sitenetsoft/quarkus-irods-dev:5.1.0` (default) and `ghcr.io/sitenetsoft/quarkus-irods-dev:4.3.5`. Zone `tempZone`, admin `rods`/`rods`, resources `demoResc` and `altResc`.

## Review Focus

1. **A cancelled or timed-out request mid-flight** must not desync the connection. The late reply is drained and discarded, and the next request gets its own reply. Test in Task 3.
2. **Concurrent multi-connection acquires**, for example two `writeParallel` calls on a small pool, must not deadlock. `withConnections(n)` is all-or-nothing, and waiters are served FIFO. Test in Task 8.
3. **Paths containing `'`, `%`, `_`, spaces or non-ASCII** must be matched literally in `list`, `metadata` and every generated GenQuery2. They must never act as wildcards or inject. Test in Task 12.
4. **Zero-byte data objects.** Writing an empty `Multi` creates an empty object, and reading it completes with no items. Test in Task 10.
5. **A server-side close of an idle pooled connection**, such as an agent timeout or a server restart, must be invisible. The next acquire reconnects and re-authenticates. Test in Task 8.

---

## File Structure

```
quarkus-irods/
  settings.gradle, build.gradle, gradle.properties, gradlew*, gradle/wrapper/*   (from quarkus-tus)
  LICENSE, NOTICE, README.md, .gitignore
  devservices-image/
    irods5/{Dockerfile, entrypoint.sh, unattended_install.json}
    irods4/{Dockerfile, entrypoint.sh, unattended_install.json}
    build.sh
  runtime/src/main/java/org/sitenetsoft/quarkus/irods/
    client/
      IrodsClient.java, BlockingIrodsClient.java, IrodsClientOptions.java
      IrodsCredentials.java, IrodsAuthenticator.java, AuthScheme.java, Negotiation.java
      IrodsException.java, IrodsAuthenticationException.java, IrodsNotFoundException.java,
      IrodsPermissionException.java, IrodsConnectionException.java, IrodsPoolExhaustedException.java
      model/        records: stat, entries, AVUs, ACLs, results, *Options, enums
      connection/   IrodsConnection.java, IrodsReply.java, ConnectionInfo.java, ApiNumbers.java, Handshake.java
      codec/        PiCodec.java, IrodsFrame.java, FrameEncoder.java, FrameDecoder.java
      auth/         AuthFlow.java, NativeAuth.java, NativeDigest.java, PamPasswordAuth.java,
                    IrodsSchemeAuth.java, AuthResult.java, DerivedCredential.java
      pool/         IrodsPool.java, PooledConnection.java, PoolOptions.java, PoolStats.java, IrodsConnector.java
      io/           IrodsDataObjectStream.java, DataObjectReader.java, DataObjectWriter.java,
                    ParallelWriter.java, FileRangeSource.java
      internal/     ErrorMapping.java, GenQuery2.java, Keywords.java
    runtime/        IrodsConfig.java, IrodsClientProducer.java, ConfigAuthenticator.java,
                    IrodsReadinessCheck.java, IrodsPoolMetricsBinder.java, devui/IrodsJsonRpcService.java
  runtime/src/test/java/.../client/testing/   FakeIrodsServer.java, IrodsServerFixture.java, RealServer.java
  deployment/src/main/java/org/sitenetsoft/quarkus/irods/deployment/
    IrodsProcessor.java, IrodsBuildTimeConfig.java
    devservices/  DevServicesIrodsProcessor.java, IrodsDevServicesConfig.java, IrodsReadyWaitStrategy.java
    devui/        IrodsDevUIProcessor.java
  deployment/src/main/resources/dev-ui/qwc-irods-card.js
  integration-tests/   IrodsTestResource.java, tests
  docs/modules/ROOT/   antora pages
  .github/workflows/   ci.yml, devservices-image.yml
```

---

### Task 1: Scaffold the Gradle extension

**Files:**
- Create: `settings.gradle`, `build.gradle`, `gradle.properties`, `gradlew`, `gradlew.bat`, `gradle/wrapper/*` (copied from `../quarkus-tus`), `.gitignore`, `LICENSE`, `NOTICE`, `README.md`
- Create: `runtime/build.gradle`, `runtime/src/main/resources/META-INF/quarkus-extension.yaml`
- Create: `deployment/build.gradle`, `deployment/src/main/java/org/sitenetsoft/quarkus/irods/deployment/IrodsProcessor.java`
- Create: `integration-tests/build.gradle`
- Test: `deployment/src/test/java/org/sitenetsoft/quarkus/irods/deployment/ExtensionLoadsTest.java`

**Interfaces:**
- Produces: projects `:runtime`, `:deployment`, `:integration-tests`. The root `publishedArtifactIds = [runtime: 'quarkus-irods', deployment: 'quarkus-irods-deployment']` follows quarkus-tus, including the artifactId trap comment. Feature name `irods`.

- [ ] **Step 1: Initialise the repo.** Run `git init` in `quarkus-irods`, then commit the spec and plan already in `docs/design/` as the first commit.
- [ ] **Step 2: Copy the build skeleton from quarkus-tus and adapt it.** Keep the publishing and signing blocks with `irods` names and the URL `https://github.com/SiteNetSoft/quarkus-irods`. Replace `sourceCompatibility 25` with `options.release = 21`. Add the test JVM args and fork cap from Global Constraints. `runtime` uses `java-library` with `api` deps `io.quarkus:quarkus-arc`, `io.quarkus:quarkus-vertx`, `io.smallrye.reactive:mutiny`, and `implementation 'org.irods:irods4j:0.8.0'` excluding `log4j-core`. `runtime` testImplementation adds JUnit, AssertJ and `org.testcontainers:testcontainers`.
- [ ] **Step 3: Write the failing test.** `ExtensionLoadsTest` uses `QuarkusUnitTest` with an empty app and asserts the app starts and that the `irods` feature appears in `FeatureBuildItem`s through a `BuildChainCustomizer`, or more simply asserts the startup log line contains `irods`.
- [ ] **Step 4: Run it.** `./gradlew :deployment:test --tests '*ExtensionLoadsTest'` should FAIL because there is no processor yet.
- [ ] **Step 5: Implement `IrodsProcessor.feature()`** returning `new FeatureBuildItem("irods")`.
- [ ] **Step 6: Run the full build.** `./gradlew build` should be green.
- [ ] **Step 7: Commit** with `chore: scaffold quarkus-irods extension`.

---

### Task 2: Frame codec

**Files:**
- Create: `runtime/src/main/java/.../client/codec/{PiCodec,IrodsFrame,FrameEncoder,FrameDecoder}.java`
- Test: `runtime/src/test/java/.../client/codec/{FrameEncoderTest,FrameDecoderTest,PiCodecTest}.java`

**Interfaces:**
- Produces:
  - `final class PiCodec`: `PiCodec()` builds `XmlUtil.getXmlMapper().copy()` once per client and never touches the static mapper again. It also exposes `Buffer toXml(Object pi)`, `<T> T fromXml(Buffer xml, Class<T> type)`, and `ObjectMapper json()`, a copy of `JsonUtil`'s mapper.
  - `record IrodsFrame(MsgHeader_PI header, Buffer body, Buffer error, Buffer bytes)`. Empty sections are `Buffer.buffer()`, never null. It has the factory `static IrodsFrame of(String type, int intInfo, Buffer body, Buffer error, Buffer bytes)`, which fills `msgLen`, `errorLen` and `bsLen` from the buffer lengths.
  - `final class FrameEncoder`: `Buffer encode(IrodsFrame f)` and `Buffer encodeHeaderOnly(MsgHeader_PI h)`. The second writes only the length prefix and header, with the length fields left exactly as given. The TLS encryption-settings message needs that.
  - `final class FrameDecoder implements Handler<Buffer>`: `FrameDecoder(PiCodec codec, Consumer<IrodsFrame> onFrame, Consumer<Throwable> onError)`. Constants `MAX_HEADER = 64 * 1024`, `MAX_BODY = 16 * 1024 * 1024` (applies to body and error), and `MAX_BYTES = 64 * 1024 * 1024`.

- [ ] **Step 1: Write failing tests.**
  - `PiCodecTest.msgHeaderRoundTrip` serialises a `MsgHeader_PI{type="RODS_API_REQ", msgLen=10, errorLen=0, bsLen=5, intInfo=633}`. It asserts the XML starts with `<MsgHeader_PI>` and contains `<intInfo>633</intInfo>`, and that parsing it back yields equal fields.
  - `FrameEncoderTest.lengthPrefixIsBigEndianHeaderLength` asserts that the first 4 bytes equal `header XML length` as a big-endian int, followed by header, body, error and bytes in order.
  - `FrameEncoderTest.headerOnlyKeepsGivenLengths` encodes `type="AES-256-CBC", msgLen=32, errorLen=8, bsLen=16`. It asserts the output length is `4 + headerXml.length()`, and that the XML holds `32/8/16`.
  - `FrameDecoderTest.decodesWhenFedOneByteAtATime`, `decodesTwoFramesCoalescedInOneBuffer` and `decodesZeroLengthSections` each assert equal sections to the encoded input.
  - `FrameDecoderTest.rejectsHeaderLengthAboveCap` feeds a prefix of `MAX_HEADER + 1`. It asserts `onError` receives an `IrodsConnectionException` with `code() == IRODSErrorCodes.SYS_HEADER_READ_LEN_ERR` and that no frame is emitted. `rejectsNegativeSectionLength` does the same for `bsLen=-1`.
- [ ] **Step 2: Run them.** `./gradlew :runtime:test --tests '*.codec.*'` should FAIL on compile.
- [ ] **Step 3: Create the exception hierarchy** so the codec can throw. `IrodsException extends RuntimeException` has `int code()`, `String codeName()` and `List<String> serverMessages()`. Its subclasses are `IrodsAuthenticationException`, `IrodsNotFoundException`, `IrodsPermissionException`, `IrodsConnectionException` and `IrodsPoolExhaustedException`, all with the same constructor `(int code, String codeName, String message, List<String> serverMessages)`. Mapping logic comes in Task 3.
- [ ] **Step 4: Implement the four codec classes.** The decoder is a state machine LENGTH → HEADER → BODY → ERROR → BYTES over an internal accumulating `Buffer`. It must always consume every section.
- [ ] **Step 5: Run the tests.** Same command; PASS.
- [ ] **Step 6: Commit** with `feat(codec): iRODS frame encoder and decoder`.

---

### Task 3: Connection request/reply, error mapping, fake server

**Files:**
- Create: `client/connection/{IrodsConnection,IrodsReply,ConnectionInfo,ApiNumbers}.java`, `client/internal/ErrorMapping.java`
- Create (test fixture): `runtime/src/test/java/.../client/testing/FakeIrodsServer.java`
- Test: `client/connection/IrodsConnectionTest.java`, `client/internal/ErrorMappingTest.java`

**Interfaces:**
- Consumes: Task 2 codec classes.
- Produces:
  - `ApiNumbers` holds `public static final int` constants: `OBJ_STAT=633`, `DATA_OBJ_UNLINK=615`, `DATA_OBJ_RENAME=627`, `DATA_OBJ_COPY=696`, `DATA_OBJ_REPL=695`, `DATA_OBJ_CHKSUM=629`, `DATA_OBJ_LSEEK=674`, `DATA_OBJ_READ=675`, `DATA_OBJ_WRITE=676`, `REPLICA_OPEN=20003`, `REPLICA_CLOSE=20004`, `TOUCH=20007`, `COLL_CREATE=681`, `RM_COLL=679`, `MOD_AVU_METADATA=706`, `MOD_ACCESS_CONTROL=707`, `ATOMIC_APPLY_METADATA_OPERATIONS=20002`, `ATOMIC_APPLY_ACL_OPERATIONS=20005`, `GENQUERY2=10221`, `SPECIFIC_QUERY=722`, `EXEC_MY_RULE=625`, `GET_LIMITED_PASSWORD=726`, `AUTHENTICATION=110000`.
  - `final class IrodsConnection`:
    - `Uni<IrodsReply> request(int apiNumber, Object bodyPi, Buffer bytes)` takes a nullable `bodyPi` and an empty-allowed `bytes`.
    - `Uni<IrodsFrame> exchange(IrodsFrame f)` and `Uni<Void> send(Buffer raw)` are package-private and used by the handshake.
    - `Uni<Void> disconnect()`, `ConnectionInfo info()`, `boolean isUsable()`, `void markBroken()`.
    - It has a package-private constructor `(NetSocket socket, Context context, PiCodec codec)`.
  - `record IrodsReply(int intInfo, Buffer body, RError_PI error, Buffer bytes, PiCodec codec)` with `<T> T body(Class<T> type)`. That method throws `IllegalStateException` when the body is empty.
  - `final class ConnectionInfo` is mutable within the package and exposes getters: `clientUser`, `clientZone`, `proxyUser`, `proxyZone`, `relVersion`, `apiVersion`, `boolean secure`, `boolean loggedIn`, `String sessionSignature`.
  - `ErrorMapping.toException(int code, RError_PI err)` returns an `IrodsException`. `ErrorMapping.codeName(int code)` and `ErrorMapping.isConnectionFatal(int code)` complete the class.
  - `FakeIrodsServer` (test): `static FakeIrodsServer start(Vertx v)` and `int port()`. It takes a script through `onFrame(Function<IrodsFrame, List<Buffer>> responder)` and `closeClientSocket()`. It records `List<IrodsFrame> received()`. It also offers `IrodsConnection connectRaw()`, which opens a connection without a handshake for tests in this task.

- [ ] **Step 1: Write the failing tests.**
  - `ErrorMappingTest`:
    - `-808000` maps to `IrodsNotFoundException` with `codeName()=="CAT_NO_ROWS_FOUND"`.
    - `-818000` maps to `IrodsPermissionException`.
    - `-826000`, `-827000`, `-840000` and `-993000` map to `IrodsAuthenticationException`.
    - `-358000`, `-310000`, `-814000` and `-817000` map to `IrodsNotFoundException`.
    - Sub-errno handling: `-818002` resolves `codeName()=="CAT_NO_ACCESS_PERMISSION"` with `code()==-818002`.
    - An unknown `-999999000` gives a plain `IrodsException` with `codeName()=="UNKNOWN"`.
    - `isConnectionFatal` is true for `-4000`, `-116000` and `-11000`, and false for `-808000`.
  - `IrodsConnectionTest.requestReturnsReply` has the fake reply `intInfo=7` with an `INT_PI` body. It asserts `reply.intInfo()==7` and `reply.body(INT_PI.class)` parses.
  - `negativeIntInfoFailsWithMappedExceptionAndServerMessages`: the reply is `intInfo=-818000` with an `RError_PI` holding one `RErrMsg_PI{msg="denied"}`. Assert `IrodsPermissionException` with `serverMessages()==List.of("denied")`.
  - `secondRequestWaitsForFirstReply`: subscribe two requests concurrently. Assert the fake received the second frame only after it sent the first reply, and that each Uni got its own `intInfo`.
  - `socketCloseFailsInFlightAndQueued` asserts both fail with `IrodsConnectionException` and that `isUsable()` is false.
  - `bodyWithoutTargetClassIsDrained`: the first reply has a body nobody reads, and the second request still gets the correct reply.
  - `cancelledRequestDoesNotDesyncNextReply` (Review Focus 1): the fake delays reply 1 by 200 ms. Request 1 runs `.ifNoItem().after(50ms).fail()`. Request 2 is issued right after and gets `intInfo=2`, not reply 1.
- [ ] **Step 2: Run them.** `./gradlew :runtime:test --tests '*IrodsConnectionTest' --tests '*ErrorMappingTest'` should FAIL.
- [ ] **Step 3: Implement `ErrorMapping`.** The base is `code - (code % 1000)`. Names come from a reflective scan of `IRODSErrorCodes`' `public static final int` fields, built once into a `Map<Integer,String>`. When several names share a value, keep the first. The subtype table matches the test values.
- [ ] **Step 4: Implement `IrodsConnection`.** Keep one in-flight slot plus an `ArrayDeque` of pending `(frame, promise)`. All state is touched only on `context`, so callers hop through `context.runOnContext`. Each Uni is lazy and sends nothing until subscription. A cancelled subscriber leaves its slot in place, and the reply is consumed and dropped. A negative `intInfo` maps through `ErrorMapping`, and a code where `isConnectionFatal` holds calls `markBroken()`.
- [ ] **Step 5: Run the tests.** Same command; PASS.
- [ ] **Step 6: Commit** with `feat(connection): request/reply over Vert.x NetSocket with error mapping`.

---

### Task 4: Handshake, negotiation and TLS upgrade

**Files:**
- Create: `client/connection/Handshake.java`, `client/Negotiation.java`, `client/IrodsClientOptions.java`
- Test: `client/connection/HandshakeTest.java`, `client/connection/NegotiationTest.java`

**Interfaces:**
- Consumes: `IrodsConnection`, `FrameEncoder.encodeHeaderOnly`, `FakeIrodsServer`.
- Produces:
  - `enum Negotiation { REQUIRE, DONT_CARE, REFUSE }`, with `static String result(Negotiation client, String serverPolicy)`. It returns `"cs_neg_result_kw=CS_NEG_USE_SSL;"`, `"cs_neg_result_kw=CS_NEG_USE_TCP;"` or `"cs_neg_result_kw=CS_NEG_FAILURE;"`.
  - `IrodsClientOptions` is an immutable record with a builder. Fields and defaults:
    - `host` = `"localhost"`, `port` = `1247`, `zone` (required), `username`.
    - `proxyUsername` and `proxyZone`, both defaulting to the client values.
    - `authScheme` = `AuthScheme.NATIVE`, `authTtlHours` = `0`, `allowInsecurePam` = `false`.
    - `negotiation` = `REQUIRE`.
    - `trustOptions` (Vert.x `TrustOptions`, nullable), `keyCertOptions` (nullable), `verifyHostname` = `true`.
    - `encryptionAlgorithm` = `"AES-256-CBC"`, `encryptionKeySize` = `32`, `encryptionSaltSize` = `8`, `encryptionHashRounds` = `16`.
    - `appName` = `"quarkus-irods"`, `tcpNoDelay` = `true`, `connectTimeout` = `Duration.ofSeconds(10)`.
    - `pool` (`PoolOptions`, Task 8), `chunkSize` = `4 * 1024 * 1024`, `parallelStreams` = `4`, `defaultResource` (nullable).
    - `build()` validates that `zone` is non-blank and that `64 KiB ≤ chunkSize ≤ 32 MiB`. It throws `IllegalArgumentException` naming the field.
  - `static Uni<IrodsConnection> Handshake.connect(Vertx vertx, IrodsClientOptions o, PiCodec codec)` returns a connected, negotiated connection that is not yet authenticated.

- [ ] **Step 1: Write the failing tests.**
  - `NegotiationTest` is parameterised over all nine client × server pairs. The four REQUIRE/DONT_CARE combinations give `CS_NEG_USE_SSL`. REQUIRE×REFUSE and REFUSE×REQUIRE give `CS_NEG_FAILURE`. The other three give `CS_NEG_USE_TCP`.
  - `HandshakeTest.sendsStartupPackWithNegotiationOption`: the fake asserts the first frame is `RODS_CONNECT` and that `StartupPack_PI.option == "quarkus-irodsrequest_server_negotiation"`, with `irodsProt=1`, `relVersion="rods4.3.2"` and `apiVersion="d"`. The fake replies `CS_NEG_PI{status=1,result="CS_NEG_REFUSE"}`. The client uses `negotiation=REFUSE`. Assert the client sent `RODS_CS_NEG_T` with `"cs_neg_result_kw=CS_NEG_USE_TCP;"`, and after the fake sends `Version_PI{relVersion="rods5.1.0"}`, assert `info().relVersion()=="rods5.1.0"` and `info().secure()==false`.
  - `failureResultFailsWithConnectionException`: the server sends `CS_NEG_REQUIRE` and the client uses `REFUSE`. Assert an `IrodsConnectionException` with `codeName()=="CLIENT_NEGOTIATION_FAILURE"`.
  - `tlsUpgradeSendsEncryptionSettingsThenSharedSecret`: the fake has a Vert.x `SelfSignedCertificate.create("localhost")`, and the client trusts it. Assert `info().secure()`. Also assert the fake received, over TLS, a header-only frame with `type="AES-256-CBC"`, `msgLen=32`, `errorLen=8` and `bsLen=16`, then a `SHARED_SECRET` frame whose 32-byte body is not all zeros.
  - `tlsHostnameMismatchFails`: the cert is for `"other.example"` and the client connects to `localhost` with `verifyHostname=true`. Assert an `IrodsConnectionException` with `codeName()=="CLIENT_TLS_FAILURE"`.
- [ ] **Step 2: Run them.** `./gradlew :runtime:test --tests '*Handshake*' --tests '*Negotiation*'` should FAIL.
- [ ] **Step 3: Implement `Negotiation.result` and `IrodsClientOptions`.**
- [ ] **Step 4: Implement `Handshake.connect`.** The sequence follows spec §Architecture 2, steps 1–5. Pass `connectTimeout` to `NetClientOptions`. The TLS step is `NetSocket.upgradeToSsl(SSLOptions)` with `setHostnameVerificationAlgorithm("HTTPS")` when `verifyHostname` is set. Use `SecureRandom` for the shared secret.
- [ ] **Step 5: Run the tests.** Same command; PASS.
- [ ] **Step 6: Commit** with `feat(connection): startup, client-server negotiation and TLS upgrade`.

---

### Task 5: Native authentication

**Files:**
- Create: `client/AuthScheme.java`, `client/IrodsCredentials.java`, `client/IrodsAuthenticator.java`, `client/auth/{AuthFlow,NativeAuth,NativeDigest,AuthResult,DerivedCredential}.java`
- Test: `client/auth/NativeDigestTest.java`, `client/auth/NativeAuthTest.java`

**Interfaces:**
- Consumes: `IrodsConnection.request`, `ApiNumbers.AUTHENTICATION`, `ApiNumbers.GET_LIMITED_PASSWORD`.
- Produces:
  - `enum AuthScheme { NATIVE("native"), PAM_PASSWORD("pam_password"), IRODS("irods") }` with `String wireName()`.
  - `sealed interface IrodsCredentials permits IrodsCredentials.Password, IrodsCredentials.SessionToken`. Both are records holding one `String value`, and their `toString()` hides the value.
  - `@FunctionalInterface interface IrodsAuthenticator { Uni<IrodsCredentials> credentials(); }`
  - `record DerivedCredential(AuthScheme scheme, IrodsCredentials credentials)` and `record AuthResult(Optional<DerivedCredential> derived)`.
  - `static Uni<AuthResult> AuthFlow.authenticate(IrodsConnection c, AuthScheme scheme, IrodsCredentials creds, IrodsClientOptions o)` sets `info().loggedIn` on success.
  - `static String NativeDigest.digest(String challenge, String userName, String password)` and `static String NativeDigest.sessionSignature(String challenge)`.

- [ ] **Step 1: Write the failing tests.** These vectors were computed from irods4j's algorithm, where `challenge = "0123456789abcdef".repeat(4)`.
  - `NativeDigestTest.knownVector` asserts `digest(challenge, "rods", "rods")` equals `"FyEC9j4SQM5mgkgToh/PrA=="`.
  - `passwordTruncatedTo50` asserts `digest(challenge, "alice", "x".repeat(60))` equals `"HuaOTfuU4ulYDqmzEOV0jQ=="`.
  - `anonymousIgnoresPassword` asserts `digest(challenge, "anonymous", "ignored")` equals `"/jof9Z87ibKtPTPwiYSHSw=="`.
  - `zeroBytesReplacedByOne` asserts `digest(challenge, "u", "pw41")` equals `"LybyNgEdRnUit7MsVigoBg=="`. The raw MD5 there is `2f26f236001d…`, so it has a zero at byte 4.
  - `sessionSignatureIsHexOfFirst16` asserts `sessionSignature(challenge)` equals `"30313233343536373839616263646566"`.
  - `NativeAuthTest.happyPath`: the fake implements the server side of the 110000 exchange. It returns `request_result` = the challenge, then accepts the right digest and replies with a context. Assert `info().loggedIn()`, `result.derived().isEmpty()`, and that the sent JSON never contains `a_pw`.
  - `NativeAuthTest.wrongPasswordFails`: the fake replies `intInfo=-826000`. Assert an `IrodsAuthenticationException`.
  - `NativeAuthTest.ttlRequestsLimitedPassword`: with `authTtlHours=8`, the fake answers API 726 with `GetLimitedPasswordOut_PI{stringToHashWith="abc"}`. Assert the flow restarts with the derived password and that `result.derived()` holds `NATIVE` and a `Password` different from the input.
- [ ] **Step 2: Run them.** `./gradlew :runtime:test --tests '*.auth.*'` should FAIL.
- [ ] **Step 3: Implement `NativeDigest`.** Port it from irods4j `NativeAuthPlugin.establishContext`. Pad or truncate the challenge to 64 chars with `\0`, and the password to 50. Skip the password for `anonymous`. Hash UTF-8 with MD5, turn zero bytes into 1, and Base64-encode.
- [ ] **Step 4: Implement `AuthFlow` and `NativeAuth`** as async state machines. Each step wraps the JSON context in `BinBytesBuf_PI` and sends it to API 110000. A context with `next_operation == "authentication_flow_complete"` before `loggedIn` fails with `CAT_INVALID_AUTHENTICATION`. Port the TTL branch from irods4j `NativeAuthPlugin.storeTimeLimitedPassword`, reusing `Obfuscation`.
- [ ] **Step 5: Run the tests.** Same command; PASS.
- [ ] **Step 6: Commit** with `feat(auth): native authentication flow`.

---

### Task 6: Dev image and real-server smoke test

**Files:**
- Create: `devservices-image/irods5/{Dockerfile,entrypoint.sh,unattended_install.json}`, `devservices-image/irods4/{...}`, `devservices-image/build.sh`
- Create (test): `runtime/src/test/java/.../client/testing/{IrodsServerFixture,RealServer}.java`
- Modify: `runtime/build.gradle` so `test` excludes tag `real-server`, and register task `realServerTest` that includes only that tag. `check` depends on both.
- Test: `runtime/src/test/java/.../client/RealServerSmokeTest.java`

**Interfaces:**
- Produces:
  - `@RealServer` is a JUnit meta-annotation for `@Tag("real-server") @ExtendWith(IrodsServerFixture.class)`.
  - `IrodsServerFixture` keeps one container per JVM. Its image comes from system property `irods.test.image`, defaulting to `ghcr.io/sitenetsoft/quarkus-irods-dev:5.1.0`. It exposes `static IrodsClientOptions.Builder options()`, pre-filled with the mapped host and port, `tempZone`, `rods` and `negotiation=REFUSE`, and `static IrodsCredentials credentials()`, returning `new Password("rods")`.
  - `build.sh <5.1.0|4.3.5>` runs `podman build --format docker -t ghcr.io/sitenetsoft/quarkus-irods-dev:<v> devservices-image/irods<major>`.

- [ ] **Step 1: Write the Dockerfiles.** Adapt irods4j's `src/test/resources/docker` setup, which is BSD-3, into one all-in-one image per major.
  - `irods5` is `FROM ubuntu:24.04` and installs `postgresql`, plus `irods-server`, `irods-database-plugin-postgres`, `irods-runtime` and `irods-icommands` at `5.1.0-0~noble`.
  - `irods4` is `FROM ubuntu:22.04` with `4.3.5-0~jammy`.
  - On first boot, `entrypoint.sh` starts PostgreSQL, creates role `irods` and database `ICAT`, substitutes `$HOSTNAME` into `unattended_install.json`, runs `setup_irods.py`, and starts the server in the background. It then creates resource `altResc` with `iadmin mkresc altResc unixfilesystem $HOSTNAME:/srv/altVault` (the entrypoint creates that directory first; a vault below `/var/lib/irods` is a protected server path in iRODS 5.1 and replication into it fails with SYS_INVALID_FILE_PATH), and runs `irodsServer --stdout` in the foreground.
  - The server `client_server_policy` is `CS_NEG_REFUSE`.
  - Add `HEALTHCHECK CMD su - irods -c ils`.
- [ ] **Step 2: Build both images.** Run `DOCKER_HOST=… ./devservices-image/build.sh 5.1.0` and `… 4.3.5`. Expect both to build. Then run one with `podman run -d -p 1247:1247` and check that `podman healthcheck run <id>` reports healthy within 3 minutes. Stop it.
- [ ] **Step 3: Write the failing test.** `RealServerSmokeTest.connectsAndAuthenticatesNative` is annotated `@RealServer`. It runs `Handshake.connect` with the fixture options, then `AuthFlow.authenticate(NATIVE, new Password("rods"))`, and asserts `info().loggedIn()` and that `info().relVersion()` starts with `"rods5.1"`. A second test, `wrongPasswordIsAuthenticationException`, covers the failure case.
- [ ] **Step 4: Implement `IrodsServerFixture`.** It uses a `GenericContainer` with port 1247 exposed. After start, it retries handshake plus native auth every 1 s for up to 180 s. Readiness means that login succeeds.
- [ ] **Step 5: Run the test against both majors.**
  - `./gradlew :runtime:realServerTest` should PASS.
  - `./gradlew :runtime:realServerTest -Dirods.test.image=ghcr.io/sitenetsoft/quarkus-irods-dev:4.3.5` should also PASS, with the version assertion adapted to `rods4.3`. Forward the property through `systemProperty` in the task.
- [ ] **Step 6: Commit** with `test: all-in-one iRODS dev images and real-server smoke test`.

---

### Task 7: pam_password and irods authentication schemes

**Files:**
- Create: `client/auth/PamPasswordAuth.java`, `client/auth/IrodsSchemeAuth.java`
- Modify: `client/auth/AuthFlow.java` to dispatch on scheme
- Test: `client/auth/PamPasswordAuthTest.java`, `client/auth/IrodsSchemeAuthTest.java`, plus a case in `RealServerSmokeTest`

**Interfaces:**
- Consumes: `NativeAuth`, `AuthFlow`, `DerivedCredential`.
- Produces: `AuthFlow.authenticate` supports all three schemes.
  - `PAM_PASSWORD` gives `derived = (NATIVE, Password(timeLimitedPassword))`.
  - `IRODS` gives `derived = (IRODS, SessionToken(token))`.
  - A `SessionToken` input to `IRODS` skips the password step.

- [ ] **Step 1: Write the failing tests** against the fake.
  - `PamPasswordAuthTest.requiresSecureConnection`: on a non-TLS connection with `allowInsecurePam=false`, assert an `IrodsAuthenticationException` before any frame is sent.
  - `PamPasswordAuthTest.exchangesForTimeLimitedPasswordThenNative`: the fake returns `request_result="tlp123"`, then runs native. Assert the native digest used `tlp123` and that the derived credential is `(NATIVE, Password("tlp123"))`.
  - `IrodsSchemeAuthTest.passwordYieldsSessionToken`: the fake returns `session_token="tok"`. Assert the derived credential is `(IRODS, SessionToken("tok"))`.
  - `IrodsSchemeAuthTest.sessionTokenSkipsPassword` asserts the sent contexts never contain `a_pw`.
  - Add `RealServerSmokeTest.irodsSchemeOn51` using `@EnabledIf` on the fixture image tag starting with `5.1`. The 5.1 scheme requires TLS by default, so set `allowInsecureIrodsScheme`. If the server refuses the scheme without TLS, mark the test `@Disabled("needs devservices TLS, see Task 21")` and leave a note in the task review.
- [ ] **Step 2: Run them.** `./gradlew :runtime:test --tests '*.auth.*'` should FAIL.
- [ ] **Step 3: Implement both flows.** Port the operation sequences from irods4j `PamPasswordAuthPlugin` and `IRODSAuthPlugin` as async steps. If the 5.1 server-side TLS rule calls for it, add the option `allowInsecureIrodsScheme` (default `false`) next to `allowInsecurePam` in `IrodsClientOptions`.
- [ ] **Step 4: Run the tests.** `./gradlew :runtime:test --tests '*.auth.*'` and `./gradlew :runtime:realServerTest` should PASS.
- [ ] **Step 5: Commit** with `feat(auth): pam_password and irods schemes`.

---

### Task 8: Parking connection pool with reconnect

**Files:**
- Create: `client/pool/{IrodsPool,PooledConnection,PoolOptions,PoolStats,IrodsConnector}.java`
- Test: `client/pool/IrodsPoolTest.java`, `client/pool/IrodsConnectorTest.java`

**Interfaces:**
- Consumes: `Handshake.connect`, `AuthFlow.authenticate`, `IrodsAuthenticator`, `DerivedCredential`.
- Produces:
  - `record PoolOptions(int maxSize, Duration acquireTimeout, Duration idleTimeout, Duration maxLifetime, Duration validationInterval)` with defaults `8`, `30s`, `5m`, `30m`, `60s`.
  - `record PoolStats(int active, int idle, int waiters, long acquisitions, long timeouts)`.
  - `final class IrodsConnector`: `IrodsConnector(Vertx, IrodsClientOptions, PiCodec, IrodsAuthenticator)` and `Uni<IrodsConnection> connect()`. The connector first tries the cached `DerivedCredential` if present. On an `IrodsAuthenticationException` it clears the cache, calls `authenticator.credentials()`, and authenticates with the configured scheme. It then stores any new derived credential. A second failure propagates.
  - `final class IrodsPool`: `IrodsPool(Vertx, PoolOptions, Supplier<Uni<IrodsConnection>> connector, Function<IrodsConnection, Uni<Void>> validator)`. Methods:
    - `Uni<PooledConnection> acquire()`
    - `<T> Uni<T> withConnection(Function<IrodsConnection, Uni<T>> fn)`
    - `<T> Uni<T> withConnections(int n, Function<List<IrodsConnection>, Uni<T>> fn)`
    - `PoolStats stats()`
    - `Uni<Void> close()`
  - `PooledConnection` has `IrodsConnection connection()` and `void release()`. `release` is idempotent and evicts when `!connection().isUsable()`.

- [ ] **Step 1: Write the failing tests.** They use a stub connector that counts calls, and fake-server connections where real sockets matter.
  - `waitersParkAndAreServedFifo`: with `maxSize=1`, acquire A, then subscribe B and C. Assert neither completes and that `stats().waiters()==2`. Release A, and assert B completes before C.
  - `acquireTimesOut`: with `acquireTimeout=100ms`, assert an `IrodsPoolExhaustedException` and `stats().timeouts()==1`.
  - `noBusySpin`: with `maxSize=1` and 50 parked waiters for 500 ms, sample process CPU time through `ManagementFactory` thread CPU for the event-loop threads. Assert it rose by less than 100 ms.
  - `brokenConnectionEvictedOnRelease`: `markBroken()` then `release()`. The next acquire calls the connector again.
  - `idleConnectionReapedAfterIdleTimeout` and `connectionPastMaxLifetimeClosedOnRelease` run with short durations.
  - `validationRunsWhenIdleLongerThanInterval`: when the validator fails, the connection is evicted and the acquire succeeds with a fresh one, retrying at most once.
  - `serverClosedIdleConnectionIsTransparent` (Review Focus 5): the fake server closes the idle socket. The next `withConnection` succeeds on a new connection, and the caller sees no error.
  - `withConnectionsIsAllOrNothing` (Review Focus 2): with `maxSize=4`, two concurrent `withConnections(3, …)` both complete, one after the other, within 2 s, with no deadlock. `withConnections(5)` fails right away with `IllegalArgumentException`.
  - `IrodsConnectorTest.cachedDerivedCredentialUsedFirst`, `expiredDerivedFallsBackToAuthenticator` and `authenticatorFailurePropagates` all run against the fake. The second asserts the authenticator was called exactly twice across the initial connect and one reconnect.
- [ ] **Step 2: Run them.** `./gradlew :runtime:test --tests '*.pool.*'` should FAIL.
- [ ] **Step 3: Implement `IrodsConnector` and `IrodsPool`.** Waiters are `Promise`s in an `ArrayDeque` of `(n, promise, timer)`. Only the head waiter may be served, so nobody can barge ahead of it. Serve it when `idle + (maxSize - total) ≥ n`. Create connections lazily. The idle reaper runs on `vertx.setPeriodic(min(idleTimeout, 30s))`. In production the validator is `GenQuery2` `select ZONE_NAME where ZONE_TYPE = 'local'`, which Task 12 provides. Here it is injected.
- [ ] **Step 4: Run the tests.** Same command; PASS.
- [ ] **Step 5: Commit** with `feat(pool): parking connection pool with reconnect and credential cache`.

---

### Task 9: IrodsClient core and object/collection operations

**Files:**
- Create: `client/IrodsClient.java`, `client/internal/Keywords.java`, `client/model/{IrodsDataObjectStat,IrodsObjectType,RemoveOptions,CopyOptions,ChecksumOptions,TouchOptions}.java`
- Test: `client/IrodsClientObjectsTest.java` (`@RealServer`)

**Interfaces:**
- Consumes: `IrodsPool`, `IrodsConnector`, `ApiNumbers`, irods4j `DataObjInp_PI`, `DataObjCopyInp_PI`, `CollInpNew_PI`, `RodsObjStat_PI` and `KeyValPair_PI`.
- Produces:
  - `IrodsClient implements AutoCloseable`:
    - `static IrodsClient create(Vertx vertx, IrodsClientOptions options, IrodsAuthenticator authenticator)`
    - `stat`, `exists`, `typeOf`, `remove`, `rename`, `copy`, `checksum`, `replicate`, `touch`, `createCollection` and `removeCollection`, with the spec's signatures.
    - `<T> Uni<T> withConnection(Function<IrodsConnection, Uni<T>> fn)`
    - `IrodsClientOptions options()`, `PoolStats poolStats()`, `ConnectionInfo serverInfo()` (the last connected one, or null), and `Uni<Void> closeAsync()`
  - Records:
    - `IrodsDataObjectStat(String path, IrodsObjectType type, long size, String owner, String ownerZone, Instant created, Instant modified, String checksum)`
    - `enum IrodsObjectType { DATA_OBJECT, COLLECTION, OTHER }`
    - `RemoveOptions(boolean force, boolean recursive)`
    - `CopyOptions(String destResource, boolean overwrite)`
    - `ChecksumOptions(boolean force, boolean verify, Integer replicaNumber)`
    - `TouchOptions(Instant mtime, boolean noCreate)`
    - Each record has `static X defaults()`.
  - `Keywords` holds string constants re-exported from irods4j `IRODSKeywords`: `FORCE_FLAG`, `RESC_NAME`, `DEST_RESC_NAME`, `REPL_NUM`, `REPLICA_TOKEN`, `RECURSIVE_OPR`, `VERIFY_CHKSUM`.

- [ ] **Step 1: Write the failing tests.** Each test works under a unique collection `/tempZone/home/rods/t-<uuid>`.
  - `createStatRemoveCollection`: `createCollection(p, true)` on a nested path. `typeOf` gives `COLLECTION`. `removeCollection(p, new RemoveOptions(true, true))` leaves `exists` false.
  - `statMissingIsNotFound` asserts an `IrodsNotFoundException`.
  - `touchCreatesEmptyObject`: `touch` then `stat`, giving `DATA_OBJECT` with `size()==0`.
  - `renameAndCopy`: the source and destination exist as expected. Copying over an existing destination without `overwrite` fails with an `IrodsException` named `OVERWRITE_WITHOUT_FORCE_FLAG`.
  - `checksumReturnsSha256Prefix`: the dev image uses SHA256, so assert the value starts with `"sha2:"`.
  - `replicateToAltResc`: after `replicate(p, "altResc")`, a GenQuery2 replica count of 2 is asserted. Use `withConnection` and a raw 10221 request here, because typed queries arrive in Task 12.
  - `typeOfOnMissingPathIsNotFound`.
- [ ] **Step 2: Run them.** `./gradlew :runtime:realServerTest --tests '*IrodsClientObjectsTest'` should FAIL.
- [ ] **Step 3: Implement `IrodsClient.create` and the operations.** Every call runs through `pool.withConnection`. Map stat times from epoch-seconds strings. `exists` maps `IrodsNotFoundException` to `false`, and other errors still propagate.
- [ ] **Step 4: Run the tests.** Same command; PASS on both images.
- [ ] **Step 5: Commit** with `feat(client): IrodsClient with object and collection operations`.

---

### Task 10: Streaming read and write

**Files:**
- Create: `client/io/{IrodsDataObjectStream,DataObjectReader,DataObjectWriter}.java`, `client/model/{ReadOptions,WriteOptions,WriteResult,OpenMode,OpenOptions}.java`
- Modify: `IrodsClient` to add `open`, `read` and `write`
- Test: `client/io/DataObjectWriterTest.java` (fake), `client/IrodsClientStreamingTest.java` (`@RealServer`)

**Interfaces:**
- Produces:
  - `enum OpenMode { READ, WRITE_TRUNCATE, WRITE_APPEND, READ_WRITE }` maps to iRODS flags. `O_RDONLY` is 0, `O_WRONLY|O_CREAT|O_TRUNC` is `1|0100|01000`, `O_WRONLY|O_CREAT|O_APPEND` is `1|0100|02000`, and `O_RDWR` is 2.
  - `ReadOptions(long offset, long length, Integer replicaNumber, String resource)`, where `length=-1` means to the end.
  - `WriteOptions(boolean append, String resource, boolean computeChecksum)`.
  - `OpenOptions(String resource, Integer replicaNumber, String replicaToken)`.
  - `WriteResult(String path, long bytesWritten, int replicaNumber, String checksum)`. The checksum is null unless one was requested.
  - `IrodsDataObjectStream` is bound to one `PooledConnection`:
    - `Uni<Buffer> read(int len)` returns an empty Buffer at EOF.
    - `Uni<Integer> write(Buffer b)`
    - `Uni<Long> seek(long offset, int whence)`
    - `Uni<Void> close(boolean updateSize, boolean updateStatus, boolean computeChecksum)` releases the connection after the close reply.
    - `String replicaToken()`, `int replicaNumber()` and `int fd()`.
  - `IrodsClient.open(path, mode, opts)` returns a stream holding a pooled connection until `close`.

- [ ] **Step 1: Write the failing tests.**
  - `DataObjectWriterTest.coalescesSmallBuffersToChunkSize`: with `chunkSize=64 KiB`, 10,000 one-byte buffers lead the fake to receive `⌈10000/65536⌉ = 1` write. The fake answers open with fd 3 and echoes the counts.
  - `splitsLargeBufferIntoChunks`: with a chunk size of 4 MiB, one 10 MiB buffer gives writes of 4, 4 and 2 MiB.
  - `upstreamFailureClosesWithoutUpdatingSize`: the upstream emits a failure after 1 chunk. Assert the fake received `REPLICA_CLOSE` with JSON `update_size=false`, and that the Uni fails with the upstream error.
  - `IrodsClientStreamingTest`:
    - `writeThenReadRoundTrip10MiB` writes random bytes and reads them back with equal SHA-256.
    - `emptyWriteCreatesEmptyObjectAndEmptyRead` (Review Focus 4) asserts the read `Multi` completes with zero items.
    - `rangedRead` uses offset 1000 and length 5000, and the bytes match.
    - `appendMode` adds to the existing size.
    - `readMissingIsNotFound`.
    - `cancelMidReadClosesDescriptorAndReleases`: take two items, then cancel. Within 2 s, `poolStats().active()==0`. A following write to the same path succeeds, which shows no replica stays locked.
    - `computeChecksumOnWrite` gives a non-null `sha2:` checksum.
- [ ] **Step 2: Run them.** `./gradlew :runtime:test --tests '*DataObjectWriterTest'` and `./gradlew :runtime:realServerTest --tests '*IrodsClientStreamingTest'` should FAIL.
- [ ] **Step 3: Implement.** `open` sends `REPLICA_OPEN` (`DataObjInp_PI`, `createMode=0600`, and keywords from options). The fd is `intInfo`. The body is a `BinBytesBuf_PI` holding JSON with `replica_token` and `data_object_info.replica_number`. `close` sends `REPLICA_CLOSE` with a `BinBytesBuf_PI` holding JSON `{fd, update_size, update_status, compute_checksum, send_notifications:true, preserve_replica_state_table:false}`.
  - `DataObjectReader` is a `Multi` that issues one `read(chunkSize)` per downstream request. It stops on an empty Buffer or on reaching `length`. On cancel, it waits for any in-flight read before closing.
  - `DataObjectWriter` accumulates up to `chunkSize` and writes. On completion it closes with `(true, true, computeChecksum)`. On failure it closes with `(false, false, false)`.
- [ ] **Step 4: Run the tests.** Same commands; PASS on both images.
- [ ] **Step 5: Commit** with `feat(io): streaming read and write with backpressure`.

---

### Task 11: Parallel write

**Files:**
- Create: `client/io/{ParallelWriter,FileRangeSource}.java`, `client/model/Range.java`
- Modify: `IrodsClient` to add `writeParallel`
- Test: `client/IrodsClientParallelWriteTest.java` (`@RealServer`), `client/io/FileRangeSourceTest.java`

**Interfaces:**
- Consumes: `IrodsPool.withConnections`, `IrodsDataObjectStream`.
- Produces:
  - `record Range(long offset, long length)`
  - `static Function<Range, Multi<Buffer>> FileRangeSource.of(Vertx vertx, Path file)` reads with `AsyncFile` from the offset.
  - `IrodsClient.writeParallel(String path, long size, Function<Range, Multi<Buffer>> source, int streams, WriteOptions opts)` returns `Uni<WriteResult>`.

- [ ] **Step 1: Write the failing tests.**
  - `FileRangeSourceTest.readsExactRange` checks offset and length bytes against `Files.readAllBytes`.
  - `parallelWrite4Streams64MiB` writes from a temp file under `build/`, then reads the object back with `read`. SHA-256 is equal and `stat.size()` equals the input size.
  - `ranges` divide `size` into `streams` contiguous ranges, and the last one takes the remainder. Assert this through a recording `source` function: 4 calls covering `[0,size)` with no gaps.
  - `streamsAbovePoolCapIsTypedError`: with `pool.maxSize=4`, `streams=4` fails before any I/O with `IllegalArgumentException` naming `parallelStreams`. The cap is `maxSize - 1`.
  - `oneStreamFailureFailsWholeWriteAndClosesAll`: the source for range 2 emits an error. The Uni fails, and `poolStats().active()==0` afterwards.
- [ ] **Step 2: Run them.** `./gradlew :runtime:realServerTest --tests '*ParallelWrite*'` should FAIL.
- [ ] **Step 3: Implement `ParallelWriter`.** Run `withConnections(streams)`. The primary opens `WRITE_TRUNCATE` to get the token. The secondaries open `READ_WRITE`, which is `O_WRONLY` with no `O_TRUNC`, and pass `REPLICA_TOKEN` and the same replica number. Each stream seeks to its offset and writes its range. Secondaries close with `(false, false, false)`. The primary closes last with `(true, true, opts.computeChecksum())`.
- [ ] **Step 4: Run the tests.** Same command; PASS.
- [ ] **Step 5: Commit** with `feat(io): parallel write with replica tokens`.

---

### Task 12: GenQuery2, listing and specific queries

**Files:**
- Create: `client/internal/GenQuery2.java`, `client/model/{GenQuery2Result,SpecificQueryResult,IrodsEntry,ListOptions,QueryOptions}.java`
- Modify: `IrodsClient` to add `query`, `queryStream`, `list` and `specificQuery`. Wire the pool validator to `GenQuery2`.
- Test: `client/internal/GenQuery2Test.java`, `client/IrodsClientQueryTest.java` (`@RealServer`)

**Interfaces:**
- Produces:
  - `GenQuery2.literal(String s)` returns a quoted, escaped GenQuery2 string literal.
  - `GenQuery2.likePrefix(String collection)` returns a LIKE pattern that matches the literal prefix plus `/%`, escaping `%` and `_`.
  - `static Uni<List<List<String>>> GenQuery2.execute(IrodsConnection c, String q, String zone)`.
  - `record GenQuery2Result(List<List<String>> rows)`, `record SpecificQueryResult(List<List<String>> rows)`, `record IrodsEntry(String path, IrodsObjectType type, long size, Instant modified)`, `record ListOptions(boolean recursive, int pageSize)` with default `(false, 1000)`, and `record QueryOptions(String zone, int pageSize)` with default `(null, 1000)`.
  - `queryStream` throws `IllegalArgumentException` when the query already contains `LIMIT` or `OFFSET`, case-insensitive. Otherwise it appends `LIMIT n OFFSET k` until a short page.

- [ ] **Step 1: Write the failing tests.**
  - `GenQuery2Test` covers escaping of `'` and `\`. Verify the exact escape rule against the real server in the test below and pin what passes.
  - `IrodsClientQueryTest`:
    - `queryReturnsRows`: `select COLL_NAME where COLL_NAME = '/tempZone/home/rods'` gives 1 row.
    - `queryStreamPages`: create 25 objects, then run `queryStream` with `pageSize=10` and `ORDER BY DATA_NAME`. Assert 25 distinct rows in order.
    - `queryStreamRejectsLimit`.
    - `listDirectChildren` returns objects and sub-collections with types, without grandchildren. `listRecursive` returns everything under the path.
    - `listReplicatedObjectOnce`: replicate to `altResc` and assert one entry.
    - `literalPathsAreNotPatterns` (Review Focus 3): collections named `a_b`, `a%b`, `it's`, `with space` and `données` each hold one object. A sibling `axb` exists as a decoy. Listing each returns exactly its own object, and `metadata()` in Task 13 reuses the same fixture.
    - `specificQueryLs`: use the built-in alias `ls` if the server has it, otherwise skip. Assert it gives rows.
- [ ] **Step 2: Run them.** `./gradlew :runtime:test --tests '*GenQuery2Test'` and `./gradlew :runtime:realServerTest --tests '*IrodsClientQueryTest'` should FAIL.
- [ ] **Step 3: Implement.** The request is `Genquery2Input_PI{query_string, zone, sql_only=0, column_mappings=0}`. The reply is `STR_PI.myStr`, a JSON array of arrays. `list` uses two queries: data objects by `COLL_NAME = <literal>` (or `COLL_NAME like <likePrefix>` plus the equality, when recursive), and collections by `COLL_PARENT_NAME = <literal>` (or LIKE when recursive). It de-duplicates objects by path. Set the pool validator in `IrodsClient.create` to `GenQuery2.execute(c, "select ZONE_NAME where ZONE_TYPE = 'local'", null).replaceWithVoid()`.
- [ ] **Step 4: Run the tests.** Same commands; PASS.
- [ ] **Step 5: Commit** with `feat(query): GenQuery2, paged listing, specific queries`.

---

### Task 13: Metadata and ACLs

**Files:**
- Create: `client/model/{Avu,AvuOperation,IrodsEntity,Permission,AclOperation}.java`
- Modify: `IrodsClient`
- Test: `client/IrodsClientMetadataAclTest.java` (`@RealServer`)

**Interfaces:**
- Produces:
  - `record Avu(String attribute, String value, String unit)`, where `unit` is nullable.
  - `record AvuOperation(Op op, Avu avu)` with `enum Op { ADD, REMOVE }`.
  - `sealed interface IrodsEntity` with records `DataObject(String path)`, `Collection(String path)`, `Resource(String name)` and `User(String name)`. Each maps to the modAVU flag (`-d`, `-C`, `-R`, `-u`) and to the atomic JSON `entity_type` (`data_object`, `collection`, `resource`, `user`).
  - `enum Permission { NULL("null"), READ("read"), WRITE("write"), OWN("own") }`.
  - `record AclOperation(String entityName, Permission permission)`.
  - `IrodsClient` gains `addMetadata`, `removeMetadata`, `setMetadata`, `atomicMetadata`, `Multi<Avu> metadata(IrodsEntity)`, `setPermission(String path, String user, String zone, Permission p, boolean recursive)` and `atomicAcl`.

- [ ] **Step 1: Write the failing tests.**
  - `addListRemoveAvuOnDataObject`.
  - `setReplacesValue`.
  - `avuOnCollection`.
  - `atomicMetadataAppliesAllOrNothing`: one batch holds two valid operations and one removal of a missing AVU. If the server reports an error, assert no change was applied. Record the server's real behaviour in the test name if it differs.
  - `metadataForLiteralPaths` reuses the Review Focus 3 fixture.
  - `setPermissionReadThenRevoke` creates user `alice` through a raw `GeneralAdminInp_PI` request on `withConnection`, then cleans up. Verify with GenQuery2 on `DATA_ACCESS_*` columns.
  - `atomicAclGrantsTwoUsers`.
- [ ] **Step 2: Run them.** `./gradlew :runtime:realServerTest --tests '*MetadataAcl*'` should FAIL.
- [ ] **Step 3: Implement.** Use `ModAVUMetadataInp_PI` with `arg0` set to `add`, `rm` or `set`, and `arg1` set to the flag. For atomic operations, send JSON in a `BinBytesBuf_PI` to APIs 20002 and 20005, matching the iRODS documentation for those payloads. `ModAccessControlInp_PI` takes `recursiveFlag`, `accessLevel`, `userName`, `zone` and `path`. `metadata()` runs GenQuery2 over `META_DATA_ATTR_*`, `META_COLL_ATTR_*`, `META_RESC_ATTR_*` or `META_USER_ATTR_*` according to the entity, filtered by literal name.
- [ ] **Step 4: Run the tests.** Same command; PASS.
- [ ] **Step 5: Commit** with `feat(client): AVU metadata and ACL operations`.

---

### Task 14: Rule execution

**Files:**
- Create: `client/model/{RuleResult,RuleOptions}.java`
- Modify: `IrodsClient`
- Test: `client/IrodsClientRuleTest.java` (`@RealServer`)

**Interfaces:**
- Produces:
  - `record RuleOptions(String ruleEngineInstance)`, defaulting to `"irods_rule_engine_plugin-irods_rule_language-instance"`.
  - `record RuleResult(Map<String,String> outputs, String stdout, String stderr)`.
  - `IrodsClient.executeRule(String ruleText, Map<String,String> inputs, List<String> outputs, RuleOptions opts)`.

- [ ] **Step 1: Write the failing tests.**
  - `echoesInputAndCapturesStdout`: `executeRule("writeLine('stdout', 'hi'); *out = *in ++ '!';", Map.of("*in", "x"), List.of("*out"), defaults)` gives `outputs.get("*out")=="x!"` and `stdout=="hi\n"`.
  - `failingRuleIsIrodsException`: `fail(-1000)` maps to an `IrodsException` with a negative `code()`.
- [ ] **Step 2: Run them.** `./gradlew :runtime:realServerTest --tests '*RuleTest'` should FAIL.
- [ ] **Step 3: Implement.** Build `ExecMyRuleInp_PI` with `myRule` wrapped as `@external rule { <ruleText> }`. Inputs are `MsParam_PI` of type `STR_PI`. Set `outParamDesc` to the outputs plus `ruleExecOut`, joined with `%`. The `KeyValPair_PI` carries the instance keyword. Read the outputs from the reply `MsParamArray_PI`, and read stdout and stderr from the `ExecCmdOut_PI` buffers.
- [ ] **Step 4: Run the tests.** Same command; PASS.
- [ ] **Step 5: Commit** with `feat(client): rule execution`.

---

### Task 15: BlockingIrodsClient

**Files:**
- Create: `client/BlockingIrodsClient.java`
- Test: `client/BlockingIrodsClientTest.java` (`@RealServer`)

**Interfaces:**
- Consumes: every `IrodsClient` method.
- Produces: `BlockingIrodsClient(IrodsClient delegate)`.
  - Every `Uni<T>` method becomes a `T` method with the same name and parameters.
  - `read` returns an `InputStream`, piped with a bounded buffer of 2 chunks and backpressure.
  - `write(String, InputStream, WriteOptions)` reads the stream on the caller thread in `chunkSize` pieces.
  - `list`, `queryStream` and `metadata` return `Stream<T>`, closed with a try-with-resources that cancels the `Multi`.
  - `withConnection` is not mirrored.

- [ ] **Step 1: Write the failing tests.**
  - `roundTripThroughStreams` writes 5 MiB from a `ByteArrayInputStream` and reads it back through `InputStream`, with equal bytes.
  - `listAsStream`.
  - `earlyStreamCloseCancels`: read 1 byte, close the `InputStream`, and within 2 s `poolStats().active()==0`.
  - `callingOnEventLoopThrows`: calling `stat` from `vertx.runOnContext` throws `IllegalStateException`.
- [ ] **Step 2: Run them.** `./gradlew :runtime:realServerTest --tests '*BlockingIrodsClientTest'` should FAIL.
- [ ] **Step 3: Implement.** Use `await().indefinitely()` and `Multi.subscribe().asStream()`. Check `Context.isOnEventLoopThread()` before blocking.
- [ ] **Step 4: Run the tests.** Same command; PASS.
- [ ] **Step 5: Commit** with `feat(client): blocking client`.

---

### Task 16: Quarkus configuration and CDI beans

**Files:**
- Create: `runtime/.../runtime/{IrodsConfig,IrodsClientProducer,ConfigAuthenticator}.java`
- Modify: `deployment/.../IrodsProcessor.java` to register the producer as `AdditionalBeanBuildItem`
- Create: `deployment/.../IrodsBuildTimeConfig.java`
- Test: `deployment/src/test/java/.../deployment/{InjectionTest,MissingZoneTest,CustomAuthenticatorTest}.java`

**Interfaces:**
- Consumes: `IrodsClient.create`, `BlockingIrodsClient`, `IrodsAuthenticator`.
- Produces:
  - `@ConfigMapping(prefix="quarkus.irods") @ConfigRoot(phase=RUN_TIME) interface IrodsConfig`. Every key and default comes from the spec's configuration table, minus `transfer.parallel-threshold`. `transfer.chunk-size` is a `MemorySize`. Durations are `Duration`. `negotiation` is `require|dont-care|refuse`, and `auth-scheme` is `native|pam_password|irods`. It also has `session-token` (optional).
  - `@ConfigMapping(prefix="quarkus.irods") @ConfigRoot(phase=BUILD_TIME) interface IrodsBuildTimeConfig` holds `health.enabled` (default `true`) and `devservices` (Task 17).
  - `IrodsClientProducer` is a `@Singleton` producer with `@Produces @ApplicationScoped IrodsClient` and `@Produces @ApplicationScoped BlockingIrodsClient`. It translates config into `IrodsClientOptions`. TLS comes from `TlsConfigurationRegistry` by `tls-configuration-name`, using that config's trust and key options plus its hostname verification. Its `@Disposes` method calls `closeAsync().await()`.
  - `ConfigAuthenticator` returns `SessionToken` when `session-token` is set, otherwise `Password(password)`. It is used only when no other `IrodsAuthenticator` bean exists (`@DefaultBean`).
  - Missing `zone` does not fail boot. The first method call on the client throws `IllegalStateException("quarkus.irods.zone is required")`.

- [ ] **Step 1: Write the failing tests** with `QuarkusUnitTest` and Dev Services disabled.
  - `InjectionTest` injects both clients and asserts the producer built options with `quarkus.irods.pool.max-size=3` (read through the public `client.options()` from Task 9) and `chunk-size=1M` → `1048576`.
  - `MissingZoneTest` checks that the app starts and that `client.stat("/x")` fails with the message above.
  - `CustomAuthenticatorTest` checks that an app bean implementing `IrodsAuthenticator` replaces `ConfigAuthenticator`, by injecting `IrodsAuthenticator` and asserting its class.
- [ ] **Step 2: Run them.** `./gradlew :deployment:test --tests '*InjectionTest' --tests '*MissingZoneTest' --tests '*CustomAuthenticatorTest'` should FAIL.
- [ ] **Step 3: Implement the config interfaces, producer, authenticator and processor registration.**
- [ ] **Step 4: Run the tests.** Same command; PASS.
- [ ] **Step 5: Commit** with `feat(runtime): quarkus.irods config and CDI producers`.

---

### Task 17: Dev Service

**Files:**
- Create: `deployment/.../devservices/{DevServicesIrodsProcessor,IrodsDevServicesConfig,IrodsReadyWaitStrategy}.java`
- Test: `deployment/src/test/java/.../deployment/DevServicesTest.java`

**Interfaces:**
- Consumes: `Handshake`, `AuthFlow` (used by the wait strategy), and the quarkus-topaz Dev Service structure as the pattern (`../quarkus-topaz/deployment/.../devservices/`).
- Produces:
  - `quarkus.irods.devservices.*` build-time keys: `enabled` (default `true`), `image-name` (default `ghcr.io/sitenetsoft/quarkus-irods-dev:5.1.0`), `port` (optional fixed host port), `zone` = `tempZone`, `username` = `rods`, `password` = `rods`, `shared` = `true`, `service-name` = `irods`.
  - The Dev Service starts when it is enabled, Docker is available, and `quarkus.irods.host` is not set. It injects `quarkus.irods.host`, `port`, `zone`, `username`, `password` and `negotiation=refuse`. It logs a `WARN` once: `"iRODS Dev Service: client-server negotiation set to 'refuse' (dev/test only, the dev image has no TLS certificate)"`.
  - `IrodsReadyWaitStrategy extends AbstractWaitStrategy` loops handshake plus native login every 1 s with a 180 s startup timeout.

- [ ] **Step 1: Write the failing test.** `DevServicesTest` is a `QuarkusUnitTest` with Dev Services enabled under the Podman env. It injects `IrodsClient` and asserts `client.exists("/tempZone/home/rods").await().indefinitely()` is true. It also asserts the config value `quarkus.irods.negotiation` is `refuse`.
- [ ] **Step 2: Run it.** `DOCKER_HOST=… TESTCONTAINERS_RYUK_DISABLED=true ./gradlew :deployment:test --tests '*DevServicesTest'` should FAIL.
- [ ] **Step 3: Implement.** Follow quarkus-topaz's `DevServicesTopazProcessor` for container lifecycle, the shared-container label `quarkus-dev-service-irods`, and restart on config change.
- [ ] **Step 4: Run it.** Same command; PASS.
- [ ] **Step 5: Commit** with `feat(devservices): iRODS Dev Service`.

---

### Task 18: Health, Dev UI and metrics

**Files:**
- Create: `runtime/.../runtime/{IrodsReadinessCheck,IrodsPoolMetricsBinder}.java`, `runtime/.../runtime/devui/IrodsJsonRpcService.java`
- Create: `deployment/.../devui/IrodsDevUIProcessor.java`, `deployment/src/main/resources/dev-ui/qwc-irods-card.js`
- Modify: `IrodsProcessor` to add health and metrics build steps gated on capabilities, and `deployment/build.gradle` to add optional `quarkus-smallrye-health-spi`, `quarkus-micrometer-spi` and `quarkus-vertx-http-dev-ui-spi`
- Test: `deployment/src/test/java/.../deployment/{ReadinessCheckTest,PoolMetricsTest}.java`

**Interfaces:**
- Produces:
  - Readiness check named `irods`, registered via `HealthBuildItem` when `quarkus.irods.health.enabled` is set. It runs the GenQuery2 probe through `withConnection` with a 5 s timeout. UP carries data `zone` and `server`. DOWN carries data `error`.
  - Micrometer gauges `irods.pool.active`, `irods.pool.idle` and `irods.pool.waiters`, and function counters `irods.pool.acquisitions` and `irods.pool.timeouts`, registered only when the `MICROMETER` capability is present.
  - The Dev UI card shows zone, server `relVersion`, `secure` (negotiation result) and `PoolStats`, read through the JSON-RPC method `info()`.

- [ ] **Step 1: Write the failing tests.**
  - `ReadinessCheckTest` (Dev Service on) asserts that `GET /q/health/ready` returns UP with check `irods`.
  - A second case sets `quarkus.irods.port` to a closed port with Dev Services off, and asserts DOWN within 6 s.
  - `PoolMetricsTest` adds `quarkus-micrometer-registry-prometheus` to test deps, calls `exists`, and asserts `/q/metrics` contains `irods_pool_acquisitions_total`.
- [ ] **Step 2: Run them.** `./gradlew :deployment:test --tests '*ReadinessCheckTest' --tests '*PoolMetricsTest'` should FAIL.
- [ ] **Step 3: Implement the check, the binder, the JSON-RPC service and the card.** Model the card on quarkus-topaz's `TopazDevUIProcessor`.
- [ ] **Step 4: Run the tests.** Same command; PASS. Then start any dev-mode app with the extension and open the Dev UI card once by hand to see it render.
- [ ] **Step 5: Commit** with `feat: readiness check, pool metrics and Dev UI card`.

---

### Task 19: Integration tests, interop and native image

**Files:**
- Create: `integration-tests/src/main/java/.../it/IrodsTestResource.java`, `integration-tests/src/main/resources/application.properties`
- Create: `integration-tests/src/test/java/.../it/{IrodsResourceTest,IrodsResourceIT,InteropTest}.java`
- Modify: `IrodsProcessor` to add native registration steps

**Interfaces:**
- Consumes: injected `IrodsClient` and `BlockingIrodsClient`, plus irods4j's high-level `IRODSConnection`, `NativeAuthPlugin` and the `IRODSDataObjectInputStream`/`OutputStream` classes for interop.
- Produces: REST endpoints under `/irods`, used by the JVM and native tests:
  - `PUT /objects?path=` (octet-stream body → `write`)
  - `GET /objects?path=` (→ `read`)
  - `PUT /objects/parallel?path=&streams=` (body spooled to `build/` → `writeParallel`)
  - `DELETE /objects?path=`
  - `GET /list?path=`
  - `GET /query?q=`
  - `POST /metadata?path=` and `GET /metadata?path=`
  - `POST /acl?path=&user=&perm=`
  - `POST /rule` (JSON `{rule, inputs, outputs}`)
  - `GET /checksum?path=`
  - `POST /collections?path=`, `POST /rename?from=&to=`, `POST /copy?from=&to=`, `POST /replicate?path=&resc=`, `POST /touch?path=`, `GET /stat?path=`

- [ ] **Step 1: Write the tests.**
  - `IrodsResourceTest` (`@QuarkusTest`, Dev Service) has one REST-assured test per endpoint, so every typed method runs at least once through CDI. One of them round-trips 8 MiB through PUT and GET.
  - `IrodsResourceIT extends IrodsResourceTest` with `@QuarkusIntegrationTest`.
  - `InteropTest` (`@QuarkusTest`):
    - `ourWriteIrods4jRead`: write with `IrodsClient`, read on a worker with irods4j `IRODSConnection` plus native auth, and assert equal bytes.
    - `irods4jWriteOurRead`, the reverse.
- [ ] **Step 2: Run the JVM tests.** `DOCKER_HOST=… TESTCONTAINERS_RYUK_DISABLED=true ./gradlew :integration-tests:test` should PASS. All the client code exists already, so a failure here means wiring.
- [ ] **Step 3: Add the native registration build steps.**
  - Add `IndexDependencyBuildItem("org.irods", "irods4j")`.
  - Add `ReflectiveClassBuildItem` with fields and methods for every class in packages `org.irods.irods4j.low_level.protocol.packing_instructions` and `org.irods.irods4j.low_level.util`, taken from the combined index, plus fields on `org.irods.irods4j.low_level.api.IRODSErrorCodes`.
  - Add `ServiceProviderBuildItem` entries for `javax.xml.stream.XMLInputFactory`, `XMLOutputFactory` and `XMLEventFactory` (Woodstox), and for `com.fasterxml.jackson.core.JsonFactory` with `XmlFactory`.
  - Add `RuntimeInitializedClassBuildItem` for any class whose static init holds a `SecureRandom`, if the native build reports one.
- [ ] **Step 4: Commit, then run the native build.** Commit first with `feat(native): register irods4j packing instructions for native image`. Then run:

```bash
DOCKER_HOST=unix:///run/user/1000/podman/podman.sock TESTCONTAINERS_RYUK_DISABLED=true \
JAVA_HOME=/usr/lib/jvm/java-25-openjdk-amd64 ./gradlew :integration-tests:testNative \
  -Dquarkus.native.enabled=true \
  -Dquarkus.native.additional-build-args=-J-XX:TieredStopAtLevel=1,--parallelism=8
```

  Expect PASS. On missing-reflection failures, add only the classes the error names, then rerun.
- [ ] **Step 5: Commit any follow-up native fixes** with `fix(native): …`.

---

### Task 20: Documentation, CI and image publishing

**Files:**
- Create: `docs/antora.yml` and `docs/modules/ROOT/{nav.adoc,pages/*.adoc}` with the pages from spec §Documentation
- Create: `.github/workflows/ci.yml`, `.github/workflows/devservices-image.yml`
- Modify: `README.md`

**Interfaces:**
- Produces:
  - In `ci.yml`, job `build` runs a matrix `irods: [5.1.0, 4.3.5]`. It builds the dev image with `docker build`, then runs `./gradlew build :runtime:realServerTest -Dirods.test.image=…`. Integration tests run on 5.1.0 only.
  - Job `native` runs on 5.1.0, the `irods5` image, and `testNative`.
  - `devservices-image.yml` runs on `workflow_dispatch` and on pushes touching `devservices-image/**`. It builds and pushes both tags to `ghcr.io/sitenetsoft/quarkus-irods-dev` with `GITHUB_TOKEN`.
  - `README.md` covers install coordinates, minimal config, a first read and write in Mutiny and blocking style, and links to the docs and to irods4j attribution.

- [ ] **Step 1: Write the pages.**
  - `configuration.adoc` includes the Quarkus-generated config doc from `build/`, following quarkus-tus's `includes/` pattern.
  - `authentication.adoc` explains the three schemes, the `require` default, the TLS registry, and the Dev Service `refuse` downgrade.
  - `transfers.adoc` explains why `write` never goes parallel by itself and gives guidance on chunk size and stream count.
  - `low-level.adoc` documents `withConnection`, `request` and the frame format.
- [ ] **Step 2: Check the docs build.** Run `npx antora --to-dir build/site docs/antora-playbook.yml` if quarkus-tus has a playbook to copy. Otherwise check the `xref`s by inspection.
- [ ] **Step 3: Check the workflows.** Run `actionlint` on both workflow files if it is installed, otherwise review them by hand.
- [ ] **Step 4: Commit** with `docs: user guide, CI and dev image publishing`.

---

### Task 21: Dev Service TLS (stretch)

**Files:**
- Modify: `IrodsDevServicesConfig` to add `tls` (default `false`), plus `DevServicesIrodsProcessor`
- Modify: both `entrypoint.sh` files to honour `IRODS_TLS_CERT` and `IRODS_TLS_KEY` env vars, setting server `client_server_policy=CS_NEG_REQUIRE` and the TLS cert paths
- Test: `deployment/src/test/java/.../deployment/DevServicesTlsTest.java`, and un-disable the TLS-dependent auth tests from Task 7

**Interfaces:**
- Produces:
  - With `quarkus.irods.devservices.tls=true`, the processor generates a self-signed cert for `localhost` under `build/irods-devservices/` and mounts it.
  - It registers TLS registry config `irods-devservices` with the cert as trust, and injects `quarkus.irods.tls-configuration-name=irods-devservices` and `negotiation=require`. It does not inject `refuse`.

- [ ] **Step 1: Write the failing test.** `DevServicesTlsTest` asserts the client's `serverInfo().secure()` is true after `exists`, and that `auth-scheme=pam_password` would pass the secure gate. Assert only the gate, because PAM itself is not configured in the image.
- [ ] **Step 2: Run it.** `./gradlew :deployment:test --tests '*DevServicesTlsTest'` should FAIL.
- [ ] **Step 3: Implement it, rebuild the images** with `build.sh`, and re-enable `RealServerSmokeTest.irodsSchemeOn51` under a TLS fixture variant.
- [ ] **Step 4: Run it.** Same command plus `:runtime:realServerTest`; PASS.
- [ ] **Step 5: Commit** with `feat(devservices): optional TLS for the iRODS Dev Service`.
