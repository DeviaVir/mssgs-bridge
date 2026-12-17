#!/usr/bin/env bash
set -euo pipefail

# Helper to register sh-mssgs with Beeper via bbctl and configure mssgs-bridge.

BRIDGE_NAME="${1:-sh-mssgs}"
CFG_DIR="${XDG_CONFIG_HOME:-$HOME/.config}/mssgs-beeper"
DATA_DIR="${XDG_DATA_HOME:-$HOME/.local/share}/mssgs-beeper"
CFG_PATH="$CFG_DIR/config.yaml"

if ! command -v bbctl >/dev/null 2>&1; then
  echo "error: bbctl is not installed. See https://github.com/beeper/bridge-manager" >&2
  exit 1
fi

mkdir -p "$CFG_DIR" "$DATA_DIR/logs"
chmod 700 "$CFG_DIR" "$DATA_DIR"

if [ ! -f "$CFG_PATH" ]; then
  echo "Generating bridgev2 config for $BRIDGE_NAME -> $CFG_PATH"
  bbctl config --type bridgev2 -o "$CFG_PATH" "$BRIDGE_NAME"
fi

python3 - "$CFG_PATH" "$DATA_DIR" <<'PY'
import sys, yaml

cfg_path, data_dir = sys.argv[1], sys.argv[2]
with open(cfg_path) as f:
    d = yaml.safe_load(f)

d.setdefault('database', {})['uri'] = f'file:{data_dir}/sh-mssgs.db?_txlock=immediate'
d.setdefault('appservice', {})['hostname'] = '127.0.0.1'
d['appservice']['port'] = 29339
d.setdefault('logging', {})['min_level'] = 'info'
for w in d.get('logging', {}).get('writers', []):
    if w.get('type') == 'file':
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

with open(cfg_path, 'w') as f:
    yaml.safe_dump(d, f, sort_keys=False)
PY
chmod 600 "$CFG_PATH"

echo ""
echo "Configured $CFG_PATH successfully."
echo "Next steps:"
echo "  1. Start the bridge:  mssgs-bridge -c $CFG_PATH"
echo "  2. In Beeper, DM @${BRIDGE_NAME}bot:beeper.local and send:"
echo "     login mcp-token $CFG_DIR/mcp.token http://127.0.0.1:7444/mcp"
