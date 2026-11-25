# Adapted from irods4j src/test/resources/docker/irods_catalog_provider_v4/Dockerfile (BSD-3-Clause).
# Changes: PostgreSQL runs in the same container (one image, no compose), iRODS 4.3.5,
# an unattended_install.json instead of setup.input, a HEALTHCHECK, and tini as PID 1 so the
# server's exited agents are reaped.
#
# All-in-one iRODS 4.3.5 dev server: zone tempZone, admin rods/rods, resources demoResc and
# altResc, client_server_policy CS_NEG_REFUSE (plain TCP only; in 4.3 that is acPreConnect
# in the stock core.re). Development and tests only.
#
# Optional TLS: start with IRODS_TLS_CERT and IRODS_TLS_KEY (PEM files) and the server switches
# to CS_NEG_REQUIRE with that certificate; see entrypoint.sh.
FROM ubuntu:22.04

SHELL [ "/bin/bash", "-c" ]
ENV DEBIAN_FRONTEND=noninteractive

RUN apt-get update && \
    apt-get install -y \
        apt-transport-https \
        ca-certificates \
        gnupg \
        wget \
    && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/* /tmp/*

# The iRODS apt repository and its signing key (https://packages.irods.org).
RUN mkdir -p /etc/apt/keyrings && \
    wget -qO - https://packages.irods.org/irods-signing-key.asc | \
        gpg \
            --no-options \
            --no-default-keyring \
            --no-auto-check-trustdb \
            --homedir /dev/null \
            --no-keyring \
            --import-options import-export \
            --output /etc/apt/keyrings/renci-irods-archive-keyring.pgp \
            --import \
        && \
    echo "deb [signed-by=/etc/apt/keyrings/renci-irods-archive-keyring.pgp arch=amd64] https://packages.irods.org/apt/ jammy main" | \
        tee /etc/apt/sources.list.d/renci-irods.list

# The catalog database (PostgreSQL) lives in this container too.
RUN apt-get update && \
    apt-get install -y \
        libcurl4-gnutls-dev \
        postgresql \
        python3 \
        python3-distro \
        python3-jsonschema \
        python3-pip \
        python3-psutil \
        python3-requests \
        rsyslog \
        tini \
        unixodbc \
    && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/* /tmp/*

ARG irods_version=4.3.5
ARG irods_package_version_suffix=-0~jammy
ARG irods_package_version=${irods_version}${irods_package_version_suffix}

RUN apt-get update && \
    apt-get install -y \
        irods-database-plugin-postgres=${irods_package_version} \
        irods-runtime=${irods_package_version} \
        irods-server=${irods_package_version} \
        irods-icommands=${irods_package_version} \
    && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/* /tmp/*

# Fixed, test-only DH parameters for the optional TLS mode: the standard group ffdhe2048 (RFC 7919),
# converted to the PKCS#3 "DH PARAMETERS" PEM the server reads. (openssl dhparam -dsaparam writes
# the X9.42 form, which the server rejects.) Public parameters, no secret; development and tests only.
RUN openssl genpkey -genparam -algorithm DH -pkeyopt group:ffdhe2048 | \
    openssl dhparam -out /usr/local/share/irods-dev-dhparams.pem && \
    head -1 /usr/local/share/irods-dev-dhparams.pem | grep -q 'BEGIN DH PARAMETERS'

COPY unattended_install.json /
COPY --chmod=755 entrypoint.sh /

EXPOSE 1247

# Healthy once the final server was started (marker written by entrypoint.sh right before exec;
# the temporary first-boot server never counts) and rods can list its home collection.
HEALTHCHECK --interval=5s --timeout=10s --start-period=30s --retries=3 \
    CMD test -f /var/lib/irods/final-server-started && su - irods -c ils

ENTRYPOINT ["/usr/bin/tini", "--", "/entrypoint.sh"]
