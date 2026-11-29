#!/bin/bash
# Adapted from irods4j src/test/resources/docker/irods_catalog_provider_v5/entrypoint.sh (BSD-3-Clause).
# Changes: starts the in-container PostgreSQL and creates the catalog database, creates the
# second resource altResc on first boot.
set -euo pipefail

# Readiness marker: only the final server counts as ready, never the temporary first-boot one.
# Cleared first, so a marker left by a previous boot (container restart) cannot signal ready.
ready_marker=/var/lib/irods/final-server-started
rm -f "${ready_marker}"

# The catalog database runs in this container.
service postgresql start
until pg_isready -h localhost -q; do
    sleep 1
done

unattended_install_file=/unattended_install.json
if [ -f "${unattended_install_file}" ]; then
    echo "First boot: creating the catalog database"
    su - postgres -c "psql -v ON_ERROR_STOP=1" <<'SQL'
CREATE USER irods WITH PASSWORD 'irods';
CREATE DATABASE "ICAT" OWNER irods;
SQL

    echo "First boot: running iRODS setup"
    # The server's own name is the container's hostname, which is only known now.
    sed -i "s/CONTAINER_HOSTNAME/${HOSTNAME}/g" "${unattended_install_file}"
    python3 /var/lib/irods/scripts/setup_irods.py --json_configuration_file "${unattended_install_file}"

    echo "First boot: creating resource altResc"
    # A temporary server for the iadmin call; stopped again before the real one starts.
    su - irods -c 'irodsServer --stdout' > /var/lib/irods/first-boot-server.log 2>&1 &
    server_pid=$!
    until su - irods -c 'ils' > /dev/null 2>&1; do
        sleep 1
    done
    # The vault must lie outside /var/lib/irods: iRODS 5 treats paths below it as protected server
    # paths and refuses to register replicas there (SYS_INVALID_FILE_PATH, -31000).
    mkdir -p /srv/altVault
    chown irods:irods /srv/altVault
    su - irods -c "iadmin mkresc altResc unixfilesystem ${HOSTNAME}:/srv/altVault"
    # The irods authentication scheme (5.1) checks a hashed password that the catalog stores only
    # when authentication/password_storage_mode is "hashed" or "both". The default "legacy" keeps just
    # the native one, and every irods-scheme login then fails with AUTHENTICATION_ERROR (-178000).
    # "both" keeps native working. The password is set again so that both forms exist.
    su - irods -c "iadmin set_grid_configuration authentication password_storage_mode both"
    su - irods -c "iadmin moduser rods password rods"
    kill -TERM "${server_pid}"
    wait "${server_pid}" || true
    # su's child may outlive su itself; wait until the server has really let go of its port.
    while pgrep -x irodsServer > /dev/null; do
        sleep 1
    done

    # Moved out of the way so a restarted container skips first-boot setup.
    mv "${unattended_install_file}" "${unattended_install_file}.processed"
fi

# Optional TLS (Dev Service devservices.tls=true): IRODS_TLS_CERT and IRODS_TLS_KEY name a PEM
# certificate and key (mounted read-only by the Dev Service). Without them nothing below runs and the
# server keeps CS_NEG_REFUSE (plain TCP). Development and tests only.
if [ -n "${IRODS_TLS_CERT:-}" ] && [ -n "${IRODS_TLS_KEY:-}" ]; then
    echo "Enabling TLS (CS_NEG_REQUIRE) with ${IRODS_TLS_CERT}"
    tls_dir=/etc/irods/ssl
    mkdir -p "${tls_dir}"
    # The mount may be unreadable for the irods user (a key owned by the host user): copy as root.
    cp "${IRODS_TLS_CERT}" "${tls_dir}/server.crt"
    cp "${IRODS_TLS_KEY}" "${tls_dir}/server.key"
    # Fixed, test-only Diffie-Hellman parameters made when the image was built (see Dockerfile).
    cp /usr/local/share/irods-dev-dhparams.pem "${tls_dir}/dhparams.pem"
    chown -R irods:irods "${tls_dir}"
    chmod 600 "${tls_dir}/server.key"
    # 5.x: the policy comes from acPreConnect in core.re (CS_NEG_REFUSE in the stock file) and the
    # certificate from the tls_server block of server_config.json. server_config's own
    # client_server_policy is kept in step.
    sed -i 's/\(acPreConnect(\*OUT) *{ *\*OUT *= *"\)CS_NEG_REFUSE/\1CS_NEG_REQUIRE/' /etc/irods/core.re
    python3 - "${tls_dir}" <<'PY'
import json, sys
tls = sys.argv[1]
path = "/etc/irods/server_config.json"
with open(path) as f:
    cfg = json.load(f)
cfg["client_server_policy"] = "CS_NEG_REQUIRE"
# tls_client is what the server itself uses to connect to a server (the delay server connects to
# its own address): it must trust the same certificate.
cfg["tls_client"] = {
    "ca_certificate_file": tls + "/server.crt",
    "verify_server": "cert",
}
cfg["tls_server"] = {
    "certificate_chain_file": tls + "/server.crt",
    "certificate_key_file": tls + "/server.key",
    "dh_params_file": tls + "/dhparams.pem",
}
with open(path, "w") as f:
    json.dump(cfg, f, indent=4)
PY
    chown irods:irods /etc/irods/server_config.json
    # The client policy must match, or the server's own healthcheck (ils as irods) is refused.
    python3 - "${tls_dir}" <<'PY'
import json, sys
tls = sys.argv[1]
path = "/var/lib/irods/.irods/irods_environment.json"
with open(path) as f:
    env = json.load(f)
env["irods_client_server_policy"] = "CS_NEG_REQUIRE"
env["irods_ssl_ca_certificate_file"] = tls + "/server.crt"
env["irods_ssl_verify_server"] = "cert"
with open(path, "w") as f:
    json.dump(env, f, indent=4)
PY
    chown irods:irods /var/lib/irods/.irods/irods_environment.json
fi

# The HEALTHCHECK requires the marker; the log line is what IrodsServerFixture (and the Dev
# Service) wait for. Both come right before exec, so they mean "the final server is starting".
touch "${ready_marker}"
echo "quarkus-irods-dev: starting final server"
exec su - irods -c 'irodsServer --stdout'
