#!/bin/bash
# Adapted from irods4j src/test/resources/docker/irods_catalog_provider_v4/entrypoint.sh (BSD-3-Clause).
# Changes: an unattended_install.json instead of setup.input, starts the in-container PostgreSQL
# and creates the catalog database, creates the second resource altResc on first boot.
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
    su - irods -c '/var/lib/irods/irodsctl start'
    su - irods -c "iadmin mkresc altResc unixfilesystem ${HOSTNAME}:/var/lib/irods/altVault"
    su - irods -c '/var/lib/irods/irodsctl stop'

    # Moved out of the way so a restarted container skips first-boot setup.
    mv "${unattended_install_file}" "${unattended_install_file}.processed"
fi

echo "Starting server"
# -u: stay in the foreground and log to stdout (iRODS 4.3).
exec su - irods -c '/usr/sbin/irodsServer -u'
