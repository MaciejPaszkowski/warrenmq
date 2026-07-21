#!/usr/bin/env bash
# configure.sh — view and edit the warrenmq server configuration.
#
# Two modes:
#   1. Interactive (no flags): asks for each value, showing the current one
#      as the default.
#   2. Flag-driven: set individual fields non-interactively, e.g.
#      ./scripts/configure.sh --amqp-port 5673 --log-level debug
#
# The script regenerates the YAML config file from the resolved values, so
# unknown/extra keys are dropped. A backup of the previous file is written
# next to it with a .bak suffix.
#
# Usage:
#   ./scripts/configure.sh                      # interactive
#   ./scripts/configure.sh --show               # print current config
#   ./scripts/configure.sh --reset              # restore factory defaults
#   ./scripts/configure.sh --amqp-port 5673 --mgmt-port 15673 --log-level debug
#
# Run from the project root.

set -euo pipefail

CONFIG_FILE="configs/mqserver.yaml"

# ---- factory defaults ----
DEF_AMQP_ADDR="127.0.0.1:5672"
DEF_HEARTBEAT="60s"
DEF_MAX_FRAME_SIZE="131072"
DEF_VHOST="/"
DEF_USERNAME="guest"
DEF_PASSWORD="guest"
DEF_STORAGE_PATH="/var/lib/warrenmq/data"
DEF_SYNC_WRITES="true"
DEF_LOG_LEVEL="info"
DEF_LOG_FORMAT="json"
DEF_MGMT_ADDR="127.0.0.1:15672"
DEF_MGMT_USERNAME="guest"
DEF_MGMT_PASSWORD="guest"

# ---- helpers ----
log()  { echo "[configure] $*" >&2; }
die()  { echo "[configure] ERROR: $*" >&2; exit 1; }

# read a single key from the YAML file (very small parser: "key: value")
# $1 = top-level section (server / storage / logging / management)
# $2 = key
# $3 = default if not found
read_key() {
    local section="$1" key="$2" default="$3"
    local in_section=0 val=""
    [ -f "$CONFIG_FILE" ] || { echo "$default"; return; }
    while IFS= read -r line; do
        case "$line" in
            "$section:") in_section=1; continue ;;
            [[:alpha:]]*:*)
                # entering a different top-level section
                in_section=0
                continue ;;
        esac
        if [ "$in_section" -eq 1 ]; then
            case "$line" in
                *"  $key:"*)
                    val="${line#*:}"
                    val="${val#"${val%%[![:space:]]*}"}"   # ltrim
                    val="${val%"${val##*[![:space:]]}"}"   # rtrim
                    echo "$val"
                    return
                    ;;
            esac
        fi
    done < "$CONFIG_FILE"
    echo "$default"
}

# split an addr:port string into host and port
# $1 = addr:port, sets global HOST / PORT
split_hostport() {
    local hp="$1"
    HOST="${hp%:*}"
    PORT="${hp##*:}"
}

# validate a port number (1..65535)
valid_port() {
    local p="$1"
    [[ "$p" =~ ^[0-9]+$ ]] || return 1
    [ "$p" -ge 1 ] && [ "$p" -le 65535 ]
}

valid_log_level() {
    case "$1" in debug|info|warn|error) return 0 ;; *) return 1 ;; esac
}
valid_log_format() {
    case "$1" in json|text) return 0 ;; *) return 1 ;; esac
}
valid_duration() {
    # accepts e.g. 60s, 10ms, 1m, 200ms
    [[ "$1" =~ ^[0-9]+(ns|us|µs|ms|s|m|h)$ ]]
}
valid_bool() { case "$1" in true|false) return 0 ;; *) return 1 ;; esac; }

# prompt with default:  $1=label $2=default  -> reads into $ANS
ask() {
    local label="$1" default="$2"
    read -r -p "$label [$default]: " ANS || true
    ANS="${ANS:-$default}"
}

# ---- argument parsing (non-interactive flags) ----
INTERACTIVE=1
DO_SHOW=0
DO_RESET=0

# current values (read from file or defaults)
CUR_AMQP_ADDR=$(read_key server amqp_addr "$DEF_AMQP_ADDR")
CUR_HEARTBEAT=$(read_key server heartbeat "$DEF_HEARTBEAT")
CUR_MAX_FRAME_SIZE=$(read_key server max_frame_size "$DEF_MAX_FRAME_SIZE")
CUR_VHOST=$(read_key server vhost "$DEF_VHOST")
CUR_USERNAME=$(read_key server username "$DEF_USERNAME")
CUR_PASSWORD=$(read_key server password "$DEF_PASSWORD")
CUR_STORAGE_PATH=$(read_key storage path "$DEF_STORAGE_PATH")
CUR_SYNC_WRITES=$(read_key storage sync_writes "$DEF_SYNC_WRITES")
CUR_LOG_LEVEL=$(read_key logging level "$DEF_LOG_LEVEL")
CUR_LOG_FORMAT=$(read_key logging format "$DEF_LOG_FORMAT")
CUR_MGMT_ADDR=$(read_key management addr "$DEF_MGMT_ADDR")
CUR_MGMT_USERNAME=$(read_key management username "$DEF_MGMT_USERNAME")
CUR_MGMT_PASSWORD=$(read_key management password "$DEF_MGMT_PASSWORD")

# working copies — modified by flags or interactive prompts
AMQP_ADDR="$CUR_AMQP_ADDR"
HEARTBEAT="$CUR_HEARTBEAT"
MAX_FRAME_SIZE="$CUR_MAX_FRAME_SIZE"
VHOST="$CUR_VHOST"
USERNAME="$CUR_USERNAME"
PASSWORD="$CUR_PASSWORD"
STORAGE_PATH="$CUR_STORAGE_PATH"
SYNC_WRITES="$CUR_SYNC_WRITES"
LOG_LEVEL="$CUR_LOG_LEVEL"
LOG_FORMAT="$CUR_LOG_FORMAT"
MGMT_ADDR="$CUR_MGMT_ADDR"
MGMT_USERNAME="$CUR_MGMT_USERNAME"
MGMT_PASSWORD="$CUR_MGMT_PASSWORD"

usage() {
    cat <<EOF
configure.sh — view and edit warrenmq server configuration

Usage:
  ./scripts/configure.sh [OPTIONS]

Modes:
  (no options)       interactive — prompt for each value
  --show             print current config and exit
  --reset            restore factory defaults and exit
  --help, -h         show this help

Options (non-interactive):
  --config <file>          target config file (default: configs/mqserver.yaml)
  --amqp-addr <host:port>  AMQP listener address
  --amqp-port <port>       AMQP listener port (host stays 0.0.0.0)
  --mgmt-addr <host:port>  management API address
  --mgmt-port <port>       management API port
  --storage-path <path>    BadgerDB data directory
  --sync-writes <bool>     true for strict durability, false for throughput
  --heartbeat <dur>        e.g. 60s, 0
  --max-frame-size <n>    AMQP max frame size in bytes
  --vhost <path>           virtual host (default /)
  --username <user>        PLAIN username
  --password <pass>        PLAIN password
  --log-level <lvl>        debug | info | warn | error
  --log-format <fmt>       json | text
EOF
}

while [ $# -gt 0 ]; do
    case "$1" in
        --help|-h) usage; exit 0 ;;
        --show) DO_SHOW=1; shift ;;
        --reset) DO_RESET=1; shift ;;
        --config) CONFIG_FILE="$2"; shift 2 ;;
        --amqp-addr) AMQP_ADDR="$2"; INTERACTIVE=0; shift 2 ;;
        --amqp-port)
            split_hostport "$AMQP_ADDR"
            AMQP_ADDR="${HOST}:$2"; INTERACTIVE=0; shift 2 ;;
        --mgmt-addr) MGMT_ADDR="$2"; INTERACTIVE=0; shift 2 ;;
        --mgmt-port)
            split_hostport "$MGMT_ADDR"
            MGMT_ADDR="${HOST}:$2"; INTERACTIVE=0; shift 2 ;;
        --storage-path) STORAGE_PATH="$2"; INTERACTIVE=0; shift 2 ;;
        --sync-writes) SYNC_WRITES="$2"; INTERACTIVE=0; shift 2 ;;
        --heartbeat) HEARTBEAT="$2"; INTERACTIVE=0; shift 2 ;;
        --max-frame-size) MAX_FRAME_SIZE="$2"; INTERACTIVE=0; shift 2 ;;
        --vhost) VHOST="$2"; INTERACTIVE=0; shift 2 ;;
        --username) USERNAME="$2"; INTERACTIVE=0; shift 2 ;;
        --password) PASSWORD="$2"; INTERACTIVE=0; shift 2 ;;
        --log-level) LOG_LEVEL="$2"; INTERACTIVE=0; shift 2 ;;
        --log-format) LOG_FORMAT="$2"; INTERACTIVE=0; shift 2 ;;
        *) die "unknown option: $1 (try --help)" ;;
    esac
done

# ---- --show ----
if [ "$DO_SHOW" -eq 1 ]; then
    echo "# $CONFIG_FILE"
    [ -f "$CONFIG_FILE" ] || { echo "(file does not exist)"; exit 0; }
    cat "$CONFIG_FILE"
    exit 0
fi

# ---- --reset ----
if [ "$DO_RESET" -eq 1 ]; then
    AMQP_ADDR="$DEF_AMQP_ADDR"; HEARTBEAT="$DEF_HEARTBEAT"
    MAX_FRAME_SIZE="$DEF_MAX_FRAME_SIZE"; VHOST="$DEF_VHOST"
    USERNAME="$DEF_USERNAME"; PASSWORD="$DEF_PASSWORD"
    STORAGE_PATH="$DEF_STORAGE_PATH"; SYNC_WRITES="$DEF_SYNC_WRITES"
    LOG_LEVEL="$DEF_LOG_LEVEL"; LOG_FORMAT="$DEF_LOG_FORMAT"
    MGMT_ADDR="$DEF_MGMT_ADDR"; MGMT_USERNAME="$DEF_MGMT_USERNAME"; MGMT_PASSWORD="$DEF_MGMT_PASSWORD"
    INTERACTIVE=0
    log "resetting to factory defaults"
fi

# ---- interactive prompts ----
if [ "$INTERACTIVE" -eq 1 ]; then
    cat <<EOF

warrenmq configuration — press Enter to keep the [default] value.

EOF
    ask "AMQP listener address (host:port)" "$AMQP_ADDR"; AMQP_ADDR="$ANS"
    ask "Heartbeat (e.g. 60s, 0 to disable)" "$HEARTBEAT"; HEARTBEAT="$ANS"
    ask "Max frame size (bytes)" "$MAX_FRAME_SIZE"; MAX_FRAME_SIZE="$ANS"
    ask "Virtual host" "$VHOST"; VHOST="$ANS"
    ask "PLAIN username" "$USERNAME"; USERNAME="$ANS"
    ask "PLAIN password" "$PASSWORD"; PASSWORD="$ANS"
    ask "Storage path (BadgerDB)" "$STORAGE_PATH"; STORAGE_PATH="$ANS"
    ask "Synchronous storage writes (true|false)" "$SYNC_WRITES"; SYNC_WRITES="$ANS"
    ask "Log level (debug|info|warn|error)" "$LOG_LEVEL"; LOG_LEVEL="$ANS"
    ask "Log format (json|text)" "$LOG_FORMAT"; LOG_FORMAT="$ANS"
    ask "Management API address (host:port)" "$MGMT_ADDR"; MGMT_ADDR="$ANS"
    ask "Management username" "$MGMT_USERNAME"; MGMT_USERNAME="$ANS"
    ask "Management password" "$MGMT_PASSWORD"; MGMT_PASSWORD="$ANS"
    echo
fi

# ---- validation ----
split_hostport "$AMQP_ADDR";  valid_port "$PORT"  || die "invalid AMQP port: $PORT"
split_hostport "$MGMT_ADDR";  valid_port "$PORT"  || die "invalid management port: $PORT"
valid_log_level "$LOG_LEVEL"  || die "invalid log level: $LOG_LEVEL (debug|info|warn|error)"
valid_log_format "$LOG_FORMAT" || die "invalid log format: $LOG_FORMAT (json|text)"
valid_duration "$HEARTBEAT"   || die "invalid heartbeat: $HEARTBEAT (e.g. 60s, 0)"
valid_bool "$SYNC_WRITES" || die "invalid sync_writes: $SYNC_WRITES (true|false)"
[[ "$MAX_FRAME_SIZE" =~ ^[0-9]+$ ]] && [ "$MAX_FRAME_SIZE" -ge 4096 ] \
    || die "invalid max_frame_size: $MAX_FRAME_SIZE (>= 4096)"
[ -n "$STORAGE_PATH" ] || die "storage path cannot be empty"

# ---- write ----
mkdir -p "$(dirname "$CONFIG_FILE")"
if [ -f "$CONFIG_FILE" ]; then
    cp "$CONFIG_FILE" "${CONFIG_FILE}.bak"
    log "backup saved to ${CONFIG_FILE}.bak"
fi

cat > "$CONFIG_FILE" <<EOF
server:
  amqp_addr: ${AMQP_ADDR}
  heartbeat: ${HEARTBEAT}
  max_frame_size: ${MAX_FRAME_SIZE}
  vhost: ${VHOST}
  username: ${USERNAME}
  password: ${PASSWORD}

storage:
  path: ${STORAGE_PATH}
  sync_writes: ${SYNC_WRITES}

logging:
  level: ${LOG_LEVEL}
  format: ${LOG_FORMAT}

management:
  addr: ${MGMT_ADDR}
  username: ${MGMT_USERNAME}
  password: ${MGMT_PASSWORD}
EOF

log "wrote $CONFIG_FILE"
echo
cat "$CONFIG_FILE"
