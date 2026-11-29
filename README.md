# quarkus-irods

A Quarkus extension providing a non-blocking [iRODS](https://irods.org) client: a Vert.x transport, a Mutiny API, a blocking view, Dev Services, a readiness check, pool metrics and native image support.

Status: pre-release (`0.1.0-SNAPSHOT`). Licensed under Apache-2.0.

## Install

```xml
<dependency>
    <groupId>org.sitenetsoft</groupId>
    <artifactId>quarkus-irods</artifactId>
    <version>0.1.0-SNAPSHOT</version>
</dependency>
```

```groovy
implementation 'org.sitenetsoft:quarkus-irods:0.1.0-SNAPSHOT'
```

Built against Quarkus 3.40.1, Java 21 or later.

## Minimal configuration

```properties
quarkus.irods.host=irods.example.org
quarkus.irods.zone=tempZone
quarkus.irods.username=alice
quarkus.irods.password=${IRODS_PASSWORD}
```

The default `quarkus.irods.negotiation=require` demands TLS. In dev and test mode, leave `quarkus.irods.host` unset and a Dev Service starts a server container; build the dev image first with `devservices-image/build.sh 5.1.0` until the image is published.

## First read and write

Mutiny:

```java
@Inject IrodsClient irods;

Uni<String> roundTrip() {
    String path = "/tempZone/home/rods/hello.txt";
    return irods.write(path, Multi.createFrom().item(Buffer.buffer("hello iRODS")), WriteOptions.defaults())
            .chain(written -> irods.read(path, ReadOptions.defaults())
                    .collect().in(Buffer::buffer, Buffer::appendBuffer))
            .map(Buffer::toString);
}
```

Blocking (not on an event-loop thread):

```java
@Inject BlockingIrodsClient irods;

String roundTrip() throws IOException {
    String path = "/tempZone/home/rods/hello.txt";
    irods.write(path, new ByteArrayInputStream("hello iRODS".getBytes()), WriteOptions.defaults());
    try (InputStream in = irods.read(path, ReadOptions.defaults())) {
        return new String(in.readAllBytes());
    }
}
```

## Documentation

The user guide is in [`docs/modules/ROOT/pages`](docs/modules/ROOT/pages/index.adoc): [configuration](docs/modules/ROOT/pages/configuration.adoc), [authentication and TLS](docs/modules/ROOT/pages/authentication.adoc), [transfers](docs/modules/ROOT/pages/transfers.adoc), [queries and rules](docs/modules/ROOT/pages/queries-and-rules.adoc), [Dev Services](docs/modules/ROOT/pages/dev-services.adoc), [health and Dev UI](docs/modules/ROOT/pages/health-and-dev-ui.adoc), [native image](docs/modules/ROOT/pages/native.adoc) and [low-level access](docs/modules/ROOT/pages/low-level.adoc).

## Attribution

The iRODS packing-instruction classes and parts of the protocol logic come from [irods4j](https://github.com/irods/irods4j) (BSD-3-Clause), the iRODS Consortium's Java library. Code adapted from it carries a header comment naming the source file. See [NOTICE](NOTICE).
