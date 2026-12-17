#!/usr/bin/env bash
set -euo pipefail

# Helper to register sh-mssgs with Beeper via bbctl and configure mssgs-bridge.

BRIDGE_NAME="${1:-sh-mssgs}"
CFG_DIR="${XDG_CONFIG_HOME:-$HOME/.config}/mssgs-beeper"
DATA_DIR="${XDG_DATA_HOME:-$HOME/.local/share}/mssgs-beeper"
CFG_PATH="$CFG_DIR/config.yaml"

for dep in bbctl python3; do
  if ! command -v "$dep" >/dev/null 2>&1; then
    echo "error: required command '$dep' is not installed." >&2
    exit 1
  fi
done

if ! python3 -c "import yaml" 2>/dev/null; then
  echo "error: PyYAML is required (install via 'pip install pyyaml' or 'apt install python3-yaml')." >&2
  exit 1
fi

mkdir -p "$CFG_DIR" "$DATA_DIR/logs"
chmod 700 "$CFG_DIR" "$DATA_DIR"

if [ ! -f "$CFG_PATH" ]; then
  echo "Generating bridgev2 config for $BRIDGE_NAME -> $CFG_PATH"
  bbctl config --type bridgev2 -o "$CFG_PATH" "$BRIDGE_NAME"
fi

TMP_CFG="$(mktemp "${CFG_PATH}.XXXXXX")"
trap 'rm -f "$TMP_CFG"' EXIT

python3 - "$CFG_PATH" "$DATA_DIR" "$TMP_CFG" <<'PY'
import sys, yaml

cfg_path, data_dir, tmp_path = sys.argv[1], sys.argv[2], sys.argv[3]
with open(cfg_path) as f:
    d = yaml.safe_load(f) or {}

db = d.setdefault('database', {})
if not db.get('uri') or db['uri'].startswith('file:sh-'):
    db['uri'] = f'file:{data_dir}/sh-mssgs.db?_txlock=immediate'

as_cfg = d.setdefault('appservice', {})
if as_cfg.get('hostname') in (None, '', '0.0.0.0'):
    as_cfg['hostname'] = '127.0.0.1'
if as_cfg.get('port') in (None, 0, 4000):
    as_cfg['port'] = 29339

log_cfg = d.setdefault('logging', {})
log_cfg.setdefault('min_level', 'info')
for w in log_cfg.get('writers', []):
    if w.get('type') == 'file' and (not w.get('filename') or w['filename'].startswith('./')):
        w['filename'] = f'{data_dir}/logs/bridge.log'

net = d.setdefault('network', {})
net.setdefault('default_mcp_url', 'http://127.0.0.1:7444/mcp')
net.setdefault('asset_base_url', 'https://app.mss.gs')
net.setdefault('poll_interval_seconds', 15)
net.setdefault('backfill_limit', 50)
net.setdefault('create_server_spaces', True)
net.setdefault('include_server_in_channel_name', True)
net.setdefault('bridge_dm_requests', True)
net.setdefault('bridge_call_notifications', True)
net.setdefault('sync_viewing_chat', True)
net.setdefault('sync_pins', True)
net.setdefault('allowed_mcp_hosts', ['127.0.0.1', 'localhost', '::1'])

with open(tmp_path, 'w') as f:
    yaml.safe_dump(d, f, sort_keys=False)
PY

chmod 600 "$TMP_CFG"
mv "$TMP_CFG" "$CFG_PATH"

echo ""
echo "Configured $CFG_PATH successfully."
echo "Next steps:"
echo "  1. Start the bridge:  mssgs-bridge -c $CFG_PATH"
echo "  2. In Beeper, DM @${BRIDGE_NAME}bot:beeper.local and send:"
echo "     login mcp-token $CFG_DIR/mcp.token http://127.0.0.1:7444/mcp"
