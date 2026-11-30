# Shared helpers for the experiment scripts:  . "$(dirname "$0")/lib.sh"
set -euo pipefail

LAB="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
DATA="${LAB}/notes/data"
mkdir -p "${DATA}"

# Single node (bootcamp-framework doc/docker/kafka/docker-compose.yml) or the three-node cluster.
if docker ps --format '{{.Names}}' | grep -qx bootcamp-kafka-1; then
  KAFKA_CONTAINER=bootcamp-kafka-1
  BOOTSTRAP=kafka-1:19092
else
  KAFKA_CONTAINER=bootcamp-kafka
  BOOTSTRAP=kafka:19092
fi
LOG_DIR=/var/lib/kafka/data

# A Kafka CLI tool inside the broker container. The container's KAFKA_HEAP_OPTS is the broker's
# heap; the tools get a small one of their own. Pass --bootstrap-server "${BOOTSTRAP}" yourself.
ktool() {
  local tool=$1
  shift
  docker exec -i -e KAFKA_HEAP_OPTS=-Xmx128m "${KAFKA_CONTAINER}" "/opt/kafka/bin/${tool}" "$@"
}

# Run a shell command in the broker container (ls the log directory, ...).
kexec() {
  docker exec "${KAFKA_CONTAINER}" "$@"
}

lab() {
  "${LAB}/bin/lab" "$@"
}

# Traffic control on the broker's interface, from a throwaway sidecar that joins the broker's
# network namespace (the broker image has no tc, and the broker itself is not touched):
#   netem add root netem delay 200ms     # every packet the broker sends is 200 ms late
#   netem del root                       # back to normal
# Applies to everything the broker sends, client responses and TCP ACKs alike.
netem() {
  local verb=$1
  shift
  docker run --rm --cap-add NET_ADMIN --network "container:${KAFKA_CONTAINER}" \
    nicolaka/netshoot:v0.16 tc qdisc "${verb}" dev eth0 "$@"
}

section() {
  printf '\n=== %s ===\n' "$*"
}
