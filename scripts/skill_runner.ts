import fs from "node:fs";
import path from "node:path";

export interface SkillInputSpec {
  field: string;
  detail: string;
}

export interface WorkflowStepSpec {
  stepTitle: string;
  actions: string[];
}

export interface SkillSpecification {
  id: string;
  slug: string;
  title: string;
  description: string;
  category: string;
  language: string;
  inputsRequired: SkillInputSpec[];
  workflowSteps: WorkflowStepSpec[];
  rules: string[];
  pitfalls: string[];
  checklist: string[];
}

export interface ValidationSummary {
  slug: string;
  ready: boolean;
  readinessPercent: number;
  presentFields: string[];
  missingFields: string[];
}

export const SKILL_SPEC: SkillSpecification = {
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
};

export function createInputTemplate(): Record<string, string> {
  const template: Record<string, string> = {};
  for (const item of SKILL_SPEC.inputsRequired) {
    template[item.field] = "";
  }
  return template;
}

export function validateSkillInput(payload: Record<string, unknown>): ValidationSummary {
  const presentFields: string[] = [];
  const missingFields: string[] = [];
  for (const item of SKILL_SPEC.inputsRequired) {
    const raw = payload[item.field];
    const hasValue = raw !== undefined && raw !== null && String(raw).trim().length > 0;
    if (hasValue) presentFields.push(item.field);
    else missingFields.push(item.field);
  }
  const total = SKILL_SPEC.inputsRequired.length;
  const readinessPercent = total > 0 ? Math.round((presentFields.length / total) * 1000) / 10 : 100;
  return { slug: SKILL_SPEC.slug, ready: missingFields.length === 0, readinessPercent, presentFields, missingFields };
}

function runCli(): void {
  const args = process.argv.slice(2);
  if (args.includes("--checklist")) {
    console.log(SKILL_SPEC.checklist.map((item, idx) => `${idx + 1}. [ ] ${item}`).join("\n"));
    return;
  }
  const tplIdx = args.indexOf("--template");
  if (tplIdx !== -1 && args[tplIdx + 1]) {
    const outPath = path.resolve(args[tplIdx + 1]);
    fs.writeFileSync(outPath, JSON.stringify(createInputTemplate(), null, 2) + "\n", "utf8");
    console.log("Wrote template:", outPath);
    return;
  }
  const valIdx = args.indexOf("--validate");
  if (valIdx !== -1 && args[valIdx + 1]) {
    const parsed = JSON.parse(fs.readFileSync(path.resolve(args[valIdx + 1]), "utf8")) as Record<string, unknown>;
    const result = validateSkillInput(parsed);
    console.log(JSON.stringify(result, null, 2));
    if (!result.ready) process.exitCode = 2;
    return;
  }
  console.log(JSON.stringify({
    id: SKILL_SPEC.id,
    slug: SKILL_SPEC.slug,
    title: SKILL_SPEC.title,
    category: SKILL_SPEC.category,
    inputs: SKILL_SPEC.inputsRequired.map((x) => x.field),
  }, null, 2));
}

if (process.argv[1] && process.argv[1].endsWith("skill_runner.ts")) {
  runCli();
}
