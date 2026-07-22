#!/bin/sh
set -eu

if [ "$#" -ne 3 ]; then
    echo "Usage: restore.sh ABSOLUTE_BACKUP.tar.gz ABSOLUTE_EMPTY_BROKER_TARGET ABSOLUTE_EMPTY_APPLICATION_TARGET" >&2
    exit 2
fi

repo_dir=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd -P)
cd "$repo_dir"
exec go run ./cmd/mqtool bundle-restore -archive "$1" -broker-target "$2" -application-target "$3"
