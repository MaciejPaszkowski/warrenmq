#!/bin/sh
set -eu

if [ "$#" -ne 3 ]; then
    echo "Usage: backup.sh ABSOLUTE_BROKER_DATA_DIR ABSOLUTE_APPLICATION_DB ABSOLUTE_OUTPUT.tar.gz" >&2
    exit 2
fi

repo_dir=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd -P)
cd "$repo_dir"
exec go run ./cmd/mqtool bundle-backup -broker-data "$1" -application-db "$2" -output "$3"
