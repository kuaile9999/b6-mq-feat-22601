#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
TARGET_APP="${1:-${BROKERSTREAM_APP_DIR:-}}"

if [ -z "$TARGET_APP" ]; then
  if [ -d "/workspace/app" ]; then
    TARGET_APP="/workspace/app"
  else
    TARGET_APP="$(cd "$SCRIPT_DIR/../environment/app" && pwd)"
  fi
fi

echo "[solve.sh] Applying BrokerStream reference solution to: $TARGET_APP"
for fn in broker_db.py pub_sub.py retry_router.py compaction_log.py producer_fence.py dlq_replay.py; do
  cp "$SCRIPT_DIR/files/$fn" "$TARGET_APP/$fn"
done
echo "[solve.sh] Applied 6 upgraded modules cleanly (seed_data.py untouched)."
