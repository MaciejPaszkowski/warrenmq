#!/bin/sh
set -eu

if [ "$#" -ne 2 ]; then
    echo "Usage: backup.sh ABSOLUTE_DATA_DIR ABSOLUTE_OUTPUT.tar.gz" >&2
    exit 2
fi

data_dir=$1
output=$2
case "$data_dir:$output" in
    /*:/*) ;;
    *) echo "Both paths must be absolute" >&2; exit 2 ;;
esac
if [ ! -d "$data_dir" ] || [ -L "$data_dir" ]; then
    echo "Data directory must be an existing, non-symlink directory" >&2
    exit 1
fi
if [ "$data_dir" = "/" ] || [ "$output" = "/" ] || [ -e "$output" ]; then
    echo "Refusing unsafe source or existing output path" >&2
    exit 1
fi
output_parent=$(dirname "$output")
if [ ! -d "$output_parent" ]; then
    echo "Output parent does not exist" >&2
    exit 1
fi

temporary=$(mktemp -d "${TMPDIR:-/tmp}/warrenmq-backup.XXXXXX")
trap 'rm -rf "$temporary"' EXIT HUP INT TERM
bundle="$temporary/warrenmq-backup"
mkdir "$bundle" "$bundle/data"
cp -a "$data_dir/." "$bundle/data/"

timestamp=$(date -u '+%Y-%m-%dT%H:%M:%SZ')
file_count=$(find "$bundle/data" -type f | wc -l | tr -d ' ')
cat > "$bundle/manifest.json" <<EOF
{
  "format": "warrenmq-cold-backup-v1",
  "broker_version": "0.3.0",
  "schema_version": "0.3.0",
  "created_at": "$timestamp",
  "file_count": $file_count
}
EOF

hash_file() {
    if command -v sha256sum >/dev/null 2>&1; then
        sha256sum "$1"
    else
        shasum -a 256 "$1"
    fi
}
(
    cd "$bundle"
    find data -type f -print | LC_ALL=C sort | while IFS= read -r file; do hash_file "$file"; done
    hash_file manifest.json
) > "$bundle/SHA256SUMS"

tar -czf "$output" -C "$temporary" warrenmq-backup
echo "Cold backup created: $output"
