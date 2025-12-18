#!/usr/bin/env bash
set -euo pipefail

DEFAULT_CONTAINERS=(raft-node1 raft-node2 raft-node3 raft-node4)
NETEM_CMD_DEFAULT='tc qdisc replace dev eth0 root netem \
  delay 100ms 50ms \
  reorder 8% \
  corrupt 5% \
  duplicate 2% 5% \
  loss 5%'
REMOVE_CMD='tc qdisc del dev eth0 root || true'

usage() {
  cat <<'USAGE'
Usage: scripts/netem.sh <apply|clear> [container...]

Commands:
  apply       Apply default netem profile (override via NETEM_CMD env)
  clear       Remove netem qdisc from containers

If no containers are specified, all compose containers are targeted.
Set NETEM_CMD to customize tc parameters when using apply.
USAGE
}

cmd=${1:-}
if [[ -z "$cmd" ]]; then
  usage
  exit 1
fi
shift || true

if ! command -v docker >/dev/null 2>&1; then
  echo "docker command not found" >&2
  exit 1
fi

containers=("$@")
if [[ ${#containers[@]} -eq 0 ]]; then
  containers=("${DEFAULT_CONTAINERS[@]}")
fi

run_for_container() {
  local container=$1
  local command=$2
  echo "[${container}] $command"
  docker exec "$container" sh -c "$command"
}

case "$cmd" in
  apply)
    NETEM_CMD=${NETEM_CMD:-$NETEM_CMD_DEFAULT}
    for container in "${containers[@]}"; do
      run_for_container "$container" "$NETEM_CMD"
    done
    ;;
  clear)
    for container in "${containers[@]}"; do
      run_for_container "$container" "$REMOVE_CMD"
    done
    ;;
  *)
    usage
    exit 1
    ;;
esac
