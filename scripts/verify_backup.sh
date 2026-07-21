#!/bin/sh
set -eu

if [ "$#" -lt 1 ] || [ "$#" -gt 2 ]; then
    echo "Usage: verify_backup.sh ABSOLUTE_BACKUP.tar.gz [EXPECTED_SCHEMA]" >&2
    exit 2
fi

archive=$1
expected_schema=${2:-0.3.0}
case "$archive" in /*) ;; *) echo "Backup path must be absolute" >&2; exit 2 ;; esac
if [ ! -f "$archive" ] || [ -L "$archive" ]; then
    echo "Backup must be an existing, non-symlink file" >&2
    exit 1
fi

tar -tzf "$archive" | while IFS= read -r entry; do
    case "$entry" in
        /*|../*|*/../*|*/..) echo "Unsafe archive path: $entry" >&2; exit 1 ;;
        warrenmq-backup|warrenmq-backup/*) ;;
        *) echo "Unexpected archive root: $entry" >&2; exit 1 ;;
    esac
done

temporary=$(mktemp -d "${TMPDIR:-/tmp}/warrenmq-verify.XXXXXX")
trap 'rm -rf "$temporary"' EXIT HUP INT TERM
tar -xzf "$archive" -C "$temporary"
bundle="$temporary/warrenmq-backup"
if [ ! -f "$bundle/manifest.json" ] || [ ! -f "$bundle/SHA256SUMS" ] || [ ! -d "$bundle/data" ]; then
    echo "Backup layout is incomplete" >&2
    exit 1
fi
if [ -n "$(find "$bundle" -type l -print -quit)" ]; then
    echo "Backup contains a symbolic link" >&2
    exit 1
fi

schema=$(sed -n 's/.*"schema_version": "\([^"]*\)".*/\1/p' "$bundle/manifest.json")
format=$(sed -n 's/.*"format": "\([^"]*\)".*/\1/p' "$bundle/manifest.json")
if [ "$format" != "warrenmq-cold-backup-v1" ] || [ "$schema" != "$expected_schema" ]; then
    echo "Backup format or schema mismatch (format=$format schema=$schema expected=$expected_schema)" >&2
    exit 1
fi

(
    cd "$bundle"
    find data -type f -print | LC_ALL=C sort
    echo manifest.json
) > "$temporary/actual-files"
awk '{print $2}' "$bundle/SHA256SUMS" | LC_ALL=C sort > "$temporary/checksummed-files"
if ! diff -u "$temporary/actual-files" "$temporary/checksummed-files" >/dev/null; then
    echo "Checksum manifest does not cover exactly the backup data files" >&2
    exit 1
fi

(
    cd "$bundle"
    if command -v sha256sum >/dev/null 2>&1; then
        sha256sum -c SHA256SUMS
    else
        shasum -a 256 -c SHA256SUMS
    fi
)
echo "Backup verified: $archive"
