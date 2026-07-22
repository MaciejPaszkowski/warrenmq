#!/bin/sh
set -eu

if [ "$#" -lt 1 ] || [ "$#" -gt 3 ]; then
    echo "Usage: compose_bundle_backup.sh ABSOLUTE_OUTPUT.tar.gz [COMPOSE_FILE] [PROJECT]" >&2
    exit 2
fi

archive=$1
compose_file=${2:-examples/flask_celery/compose.production.yml}
project=${3:-warrenmq-production}
case "$archive" in /*) ;; *) echo "Output path must be absolute" >&2; exit 2 ;; esac
if [ -e "$archive" ]; then
    echo "Output path already exists" >&2
    exit 1
fi
backup_directory=$(dirname "$archive")
backup_filename=$(basename "$archive")
if [ ! -d "$backup_directory" ] || [ -L "$backup_directory" ]; then
    echo "Output parent must be an existing, non-symlink directory" >&2
    exit 1
fi

repo_dir=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd -P)
cd "$repo_dir"
compose() {
    BACKUP_DIRECTORY=$backup_directory BACKUP_FILENAME=$backup_filename \
        docker compose -p "$project" -f "$compose_file" "$@"
}
restart_required=0
restart_services() {
    compose up -d --wait warrenmq
    compose run --rm topology
    compose up -d outbox celery
    compose up -d flask management-proxy
}
cleanup() {
    if [ "$restart_required" -eq 1 ]; then
        restart_services
    fi
}
trap cleanup EXIT HUP INT TERM

compose stop flask outbox celery
compose stop management-proxy
compose stop warrenmq
restart_required=1
compose run --rm backup
compose run --rm verify-backup
restart_services
restart_required=0
echo "System backup created and verified: $archive"
