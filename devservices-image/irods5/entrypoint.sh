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
    kill -TERM "${server_pid}"
    wait "${server_pid}" || true
    # su's child may outlive su itself; wait until the server has really let go of its port.
    while pgrep -x irodsServer > /dev/null; do
        sleep 1
    done

    # Moved out of the way so a restarted container skips first-boot setup.
    mv "${unattended_install_file}" "${unattended_install_file}.processed"
fi

# The HEALTHCHECK requires the marker; the log line is what IrodsServerFixture (and the Dev
# Service) wait for. Both come right before exec, so they mean "the final server is starting".
touch "${ready_marker}"
echo "quarkus-irods-dev: starting final server"
exec su - irods -c 'irodsServer --stdout'
