#!/bin/bash
# Adapted from irods4j src/test/resources/docker/irods_catalog_provider_v5/entrypoint.sh (BSD-3-Clause).
# Changes: starts the in-container PostgreSQL and creates the catalog database, creates the
# second resource altResc on first boot.
set -euo pipefail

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
    su - irods -c "iadmin mkresc altResc unixfilesystem ${HOSTNAME}:/var/lib/irods/altVault"
    kill -TERM "${server_pid}"
    wait "${server_pid}" || true
    # su's child may outlive su itself; wait until the server has really let go of its port.
    while pgrep -x irodsServer > /dev/null; do
        sleep 1
    done

    # Moved out of the way so a restarted container skips first-boot setup.
    mv "${unattended_install_file}" "${unattended_install_file}.processed"
fi

echo "Starting server"
exec su - irods -c 'irodsServer --stdout'
