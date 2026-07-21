#!/bin/sh
set -eu

if [ "$#" -ne 2 ]; then
    echo "Usage: restore.sh ABSOLUTE_BACKUP.tar.gz ABSOLUTE_EMPTY_TARGET_DIR" >&2
    exit 2
fi

archive=$1
target=$2
case "$archive:$target" in /*:/*) ;; *) echo "Both paths must be absolute" >&2; exit 2 ;; esac
if [ "$target" = "/" ] || [ ! -d "$target" ] || [ -L "$target" ]; then
    echo "Target must be an existing, empty, non-symlink directory other than /" >&2
    exit 1
fi
target_canonical=$(CDPATH= cd -- "$target" && pwd -P)
target=$target_canonical
if [ -n "$(find "$target" -mindepth 1 -maxdepth 1 -print -quit)" ]; then
    echo "Target directory is not empty" >&2
    exit 1
fi

script_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd -P)
"$script_dir/verify_backup.sh" "$archive" 0.3.0

temporary=$(mktemp -d "${TMPDIR:-/tmp}/warrenmq-restore.XXXXXX")
trap 'rm -rf "$temporary"' EXIT HUP INT TERM
tar -xzf "$archive" -C "$temporary"
cp -a "$temporary/warrenmq-backup/data/." "$target/"
echo "Backup restored to: $target"
