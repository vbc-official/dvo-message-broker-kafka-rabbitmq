#!/usr/bin/env bash
set -euo pipefail

SKILL_ID="146"
SKILL_SLUG="dvo-message-broker-kafka-rabbitmq"
REPO_URL="https://github.com/vbc-official/dvo-message-broker-kafka-rabbitmq.git"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

show_help() {
  cat <<EOF
Usage: bash scripts/quickstart.sh [--info | --inputs | --checklist | --template FILE | --validate FILE | --install DIR]
Skill: [${SKILL_ID}] ${SKILL_SLUG}
EOF
}

show_info() {
  printf 'Skill ID: %s\n' "${SKILL_ID}"
  printf 'Slug:     %s\n' "${SKILL_SLUG}"
  printf 'Repo:     %s\n' "${REPO_URL}"
}

show_inputs() {
  printf 'Required inputs for %s:\n' "${SKILL_SLUG}"
  printf '  - %s: %s\n' "Broker Engine" "Apache Kafka (MSK/Confluent/Strimzi) or RabbitMQ (Quorum/Classic queues)."
  printf '  - %s: %s\n' "Throughput & Ordering" "Peak messages/sec, average payload size, and ordering key requirements (e.g., user_id)."
  printf '  - %s: %s\n' "Delivery & Retry SLA" "Acceptable processing latency, retry backoff schedule, and max retry attempts."
  printf '  - %s: %s\n' "Retention & Storage" "Topic retention hours/bytes, replication factor, and min.insync.replicas."
}

show_checklist() {
  printf 'Verification checklist for %s:\n' "${SKILL_SLUG}"
  printf '%s\n' "1. [ ] Topic/queue configuration with durability settings and partition sizing rationale"
  printf '%s\n' "2. [ ] Tuned consumer prefetch/poll config and idempotency strategy"
  printf '%s\n' "3. [ ] Retry + Dead Letter Queue topology with diagnostic headers"
  printf '%s\n' "4. [ ] Consumer lag/DLQ alerts and tested DLQ replay procedure"
}

MODE="${1:---info}"
case "${MODE}" in
  --help|-h) show_help ;;
  --info) show_info ;;
  --inputs) show_inputs ;;
  --checklist) show_checklist ;;
  --template)
    OUT_FILE="${2:-input-template.json}"
    if command -v python >/dev/null 2>&1; then python "${SCRIPT_DIR}/run_skill.py" --template "${OUT_FILE}"; else node "${SCRIPT_DIR}/validate_skill.js" --template "${OUT_FILE}"; fi
    ;;
  --validate)
    IN_FILE="${2:?Missing input JSON file path}"
    if command -v python >/dev/null 2>&1; then python "${SCRIPT_DIR}/run_skill.py" --validate "${IN_FILE}"; else node "${SCRIPT_DIR}/validate_skill.js" --validate "${IN_FILE}"; fi
    ;;
  --install)
    TARGET_DIR="${2:-.agents/skills/${SKILL_SLUG}}"
    git clone "${REPO_URL}" "${TARGET_DIR}"
    ;;
  *)
    show_help
    exit 1
    ;;
esac
