#!/bin/sh
set -euo pipefail

NODE_IP="${NODE_IP:-node}"
NODE_PORT="${NODE_PORT:-5001}"
CONTACT_ADDRESS="${CONTACT_ADDRESS:-}"
PUBLIC_ADDRESS="${PUBLIC_ADDRESS:-}"

ARGS="--ip ${NODE_IP} --port ${NODE_PORT}"

if [ -n "$CONTACT_ADDRESS" ]; then
  ARGS="${ARGS} --contact ${CONTACT_ADDRESS}"
fi

if [ -n "$PUBLIC_ADDRESS" ]; then
  ARGS="${ARGS} --public-address ${PUBLIC_ADDRESS}"
fi

echo "[docker-entry] Starting Raft node at ${NODE_IP}:${NODE_PORT} ${CONTACT_ADDRESS:+(contact: $CONTACT_ADDRESS)}"

exec node dist/server.js ${ARGS}
