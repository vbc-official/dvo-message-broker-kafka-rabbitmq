#!/usr/bin/env python3
"""Python runner and input validator for dvo-message-broker-kafka-rabbitmq."""

import argparse
import json
import sys
from pathlib import Path
from typing import Any, Dict, List

SKILL_SPEC: Dict[str, Any] = json.loads(r"""{
  "id": "146",
  "slug": "dvo-message-broker-kafka-rabbitmq",
  "title": "Operating Kafka and RabbitMQ Partitions, Consumers, and DLQs",
  "description": "Designs and operates resilient Apache Kafka and RabbitMQ topologies with partition/queue sizing, idempotent consumers, backpressure, and Dead Letter Queue replay.",
  "category": "Cloud, DevOps & Platform",
  "language": "en",
  "nd30Compliant": false,
  "inputsRequired": [
    {
      "field": "Broker Engine",
      "detail": "Apache Kafka (MSK/Confluent/Strimzi) or RabbitMQ (Quorum/Classic queues)."
    },
    {
      "field": "Throughput & Ordering",
      "detail": "Peak messages/sec, average payload size, and ordering key requirements (e.g., user_id)."
    },
    {
      "field": "Delivery & Retry SLA",
      "detail": "Acceptable processing latency, retry backoff schedule, and max retry attempts."
    },
    {
      "field": "Retention & Storage",
      "detail": "Topic retention hours/bytes, replication factor, and min.insync.replicas."
    }
  ],
  "workflowSteps": [
    {
      "stepTitle": "Size Topics, Partitions, and Replication",
      "actions": [
        "Set Kafka replication.factor=3 and min.insync.replicas=2 with producer acks=all for durability (or RabbitMQ Quorum Queues).",
        "Choose partition count >= max expected consumer instances and choose a well-distributed partition key to avoid hot partitions."
      ]
    },
    {
      "stepTitle": "Configure Consumer Concurrency and Backpressure",
      "actions": [
        "Tune max.poll.records / max.poll.interval.ms (Kafka) or prefetch_count (RabbitMQ) so slow handlers do not trigger false consumer rebalances.",
        "Commit offsets/acks only after durable processing completes."
      ]
    },
    {
      "stepTitle": "Implement Tiered Retries and Dead Letter Queues",
      "actions": [
        "Distinguish transient errors (network timeout -> exponential backoff retry) from permanent errors (schema/validation -> immediate DLQ).",
        "Attach diagnostic headers (error reason, original topic/partition, retry count, timestamp) to DLQ messages."
      ]
    },
    {
      "stepTitle": "Build Safe DLQ Monitoring and Replay",
      "actions": [
        "Alert on DLQ message arrival and sustained consumer lag growth.",
        "Provide a documented, idempotent DLQ replay script or tool with rate limiting."
      ]
    },
    {
      "stepTitle": "Load-Test Rebalances and Poison-Pill Handling",
      "actions": [
        "Inject malformed payloads to verify they land in the DLQ after N retries without stalling healthy messages.",
        "Kill a consumer pod mid-batch and verify graceful rebalance and zero lost messages."
      ]
    }
  ],
  "rules": [
    "Kafka durability triad: replication.factor >= 3, min.insync.replicas = 2, producer acks = all.",
    "RabbitMQ prefetch rule: never leave prefetch_count = 0 (unlimited) in production; start with 10-50 per worker.",
    "Kafka max consumers in one group <= number of partitions; extra consumers sit idle."
  ],
  "pitfalls": [
    "Doing synchronous slow HTTP calls inside a Kafka poll loop exceeding max.poll.interval.ms, causing endless rebalance storms.",
    "Requeueing a poison-pill message back to the head of a RabbitMQ queue in an infinite tight loop, burning 100% CPU.",
    "Using a low-cardinality partition key (e.g., country or boolean), overloading 1 partition while 11 others sit empty."
  ],
  "checklist": [
    "Topic/queue configuration with durability settings and partition sizing rationale",
    "Tuned consumer prefetch/poll config and idempotency strategy",
    "Retry + Dead Letter Queue topology with diagnostic headers",
    "Consumer lag/DLQ alerts and tested DLQ replay procedure"
  ]
}""")


def build_template() -> Dict[str, str]:
    """Create starter JSON keyed by every required field."""
    return {item["field"]: "" for item in SKILL_SPEC["inputsRequired"]}


def validate_payload(payload: Dict[str, Any]) -> Dict[str, Any]:
    """Validate input JSON against required fields."""
    missing: List[str] = []
    present: List[str] = []
    for item in SKILL_SPEC["inputsRequired"]:
        field = item["field"]
        val = payload.get(field)
        if val is None or (isinstance(val, str) and not val.strip()):
            missing.append(field)
        else:
            present.append(field)
    total = len(SKILL_SPEC["inputsRequired"])
    score = round((len(present) / total) * 100, 1) if total else 100.0
    return {
        "skill": SKILL_SPEC["slug"],
        "ready": len(missing) == 0,
        "readinessPercent": score,
        "presentFields": present,
        "missingFields": missing,
    }


def render_runbook(payload: Dict[str, Any]) -> str:
    """Render structured Markdown runbook from supplied inputs."""
    lines = [
        f"# Runbook: [{SKILL_SPEC['id']}] {SKILL_SPEC['title']}",
        f"- Category: {SKILL_SPEC['category']}",
        "",
        "## Provided Inputs",
    ]
    for item in SKILL_SPEC["inputsRequired"]:
        field = item["field"]
        lines.append(f"- **{field}**: {payload.get(field, '<missing>')}")
    lines.append("")
    lines.append("## Workflow Steps")
    for idx, step in enumerate(SKILL_SPEC["workflowSteps"], start=1):
        lines.append(f"{idx}. **{step['stepTitle']}**")
        for act in step["actions"]:
            lines.append(f"   - {act}")
    lines.append("")
    lines.append("## Checklist")
    for chk in SKILL_SPEC["checklist"]:
        lines.append(f"- [ ] {chk}")
    return "\n".join(lines)


def export_markdown_report(payload: Dict[str, Any], out_path: Path) -> None:
    """Write a complete Markdown audit and checklist report to disk."""
    validation = validate_payload(payload)
    sections = [
        render_runbook(payload),
        "",
        "## Readiness Assessment",
        f"- Ready: {validation['ready']}",
        f"- Readiness Score: {validation['readinessPercent']}%",
        f"- Missing Fields: {', '.join(validation['missingFields']) or 'None'}",
        "",
        "## Key Rules & Guardrails",
    ]
    for rule in SKILL_SPEC["rules"]:
        sections.append(f"- {rule}")
    sections.append("")
    sections.append("## Common Pitfalls")
    for pitfall in SKILL_SPEC["pitfalls"]:
        sections.append(f"- {pitfall}")
    out_path.write_text("\n".join(sections) + "\n", encoding="utf-8")


def main() -> int:
    parser = argparse.ArgumentParser(description=f"Runner for {SKILL_SPEC['slug']}")
    parser.add_argument("--info", action="store_true")
    parser.add_argument("--checklist", action="store_true")
    parser.add_argument("--template", metavar="FILE")
    parser.add_argument("--validate", metavar="FILE")
    parser.add_argument("--runbook", metavar="FILE")
    args = parser.parse_args()

    if args.template:
        out_path = Path(args.template)
        out_path.write_text(json.dumps(build_template(), indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
        print(f"Wrote starter input template to {out_path}")
        return 0
    if args.validate:
        data = json.loads(Path(args.validate).read_text(encoding="utf-8"))
        report = validate_payload(data)
        print(json.dumps(report, indent=2, ensure_ascii=False))
        return 0 if report["ready"] else 2
    if args.runbook:
        data = json.loads(Path(args.runbook).read_text(encoding="utf-8"))
        print(render_runbook(data))
        return 0
    if args.checklist:
        for idx, chk in enumerate(SKILL_SPEC["checklist"], start=1):
            print(f"{idx}. [ ] {chk}")
        return 0

    print(json.dumps({
        "id": SKILL_SPEC["id"],
        "slug": SKILL_SPEC["slug"],
        "title": SKILL_SPEC["title"],
        "category": SKILL_SPEC["category"],
        "requiredInputCount": len(SKILL_SPEC["inputsRequired"]),
        "workflowStepCount": len(SKILL_SPEC["workflowSteps"]),
    }, indent=2, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
