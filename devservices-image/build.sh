#!/bin/bash
# Builds one all-in-one iRODS dev image with a local tag (never pushed by this script).
# Usage: devservices-image/build.sh <5.1.0|4.3.5>
# podman needs --format docker, otherwise the image's HEALTHCHECK is dropped (OCI has none).
set -euo pipefail

version="${1:-}"
case "${version}" in
    5.1.0) major=5 ;;
    4.3.5) major=4 ;;
    *)
        echo "usage: $0 <5.1.0|4.3.5>" >&2
        exit 2
        ;;
esac

here="$(cd "$(dirname "$0")" && pwd)"
podman build --format docker -t "ghcr.io/sitenetsoft/quarkus-irods-dev:${version}" "${here}/irods${major}"
