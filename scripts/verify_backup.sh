#!/bin/sh
set -eu

if [ "$#" -ne 1 ]; then
    echo "Usage: verify_backup.sh ABSOLUTE_BACKUP.tar.gz" >&2
    exit 2
fi

repo_dir=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd -P)
cd "$repo_dir"
exec go run ./cmd/mqtool bundle-verify -archive "$1"
