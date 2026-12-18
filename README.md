# Operating Kafka and RabbitMQ Partitions, Consumers, and DLQs (Vận hành Kafka và RabbitMQ: Partition, Consumer và Dead Letter Queue)

> **Category / Danh mục:** Cloud, DevOps & Platform | **Repository:** `vbc-official/dvo-message-broker-kafka-rabbitmq` | **License:** MIT

- **EN:** Designs and operates resilient Apache Kafka and RabbitMQ topologies with partition/queue sizing, idempotent consumers, backpressure, and Dead Letter Queue replay.
- **VI:** **Vận hành Kafka và RabbitMQ: Partition, Consumer và Dead Letter Queue** - Thiết kế và vận hành hệ thống Apache Kafka và RabbitMQ bền bỉ với kích thước partition/queue hợp lý, consumer idempotent, backpressure và xử lý lại Dead Letter Queue.

---

## 1. Overview & Core Capabilities / Tổng quan & Chức năng

This bilingual SEO skill equips AI agents and practitioners with a complete, repeatable execution workflow for **Operating Kafka and RabbitMQ Partitions, Consumers, and DLQs** (**Vận hành Kafka và RabbitMQ: Partition, Consumer và Dead Letter Queue**):
1. **Input Schema Enforcement / Kiểm tra đầu vào:** Validates 4 required input fields before execution begins.
2. **Structured 5-Step Workflow / Quy trình 5 bước chuẩn:** Guides execution from discovery and standards checks through final deliverable generation.
3. **Guardrails & Quality Gate / Kiểm soát chất lượng:** Enforces domain rules, highlights common failure modes, and provides a 4-item verification checklist.

## 2. When to Use & Sample Prompts / Khi nào sử dụng & Câu lệnh mẫu

- Consumer lag grows uncontrollably during traffic spikes or poison-pill messages block an entire partition/queue.
- Choosing partition counts, replication factors, consumer group concurrency, or quorum queues.
- Implementing safe retry backoff and Dead Letter Queue (DLQ) inspection and replay workflows.

**Sample Prompts (EN / VI):**
- *"Use `dvo-message-broker-kafka-rabbitmq` to execute Operating Kafka and RabbitMQ Partitions, Consumers, and DLQs for my current project."*
- *"Áp dụng skill `dvo-message-broker-kafka-rabbitmq` (Vận hành Kafka và RabbitMQ: Partition, Consumer và Dead Letter Queue) cho dự án hiện tại và xuất checklist nghiệm thu."*
- *"Generate the required input template and verification checklist for Operating Kafka and RabbitMQ Partitions, Consumers, and DLQs."*

## 3. Core Principles & Standards / Nguyên tắc & Tiêu chuẩn

- Design every consumer to be idempotent because distributed brokers guarantee at-least-once delivery under network retries.
- Route unprocessable poison-pill messages to a Dead Letter Queue (DLQ) after bounded retries instead of infinite requeue loops.
- In Kafka, parallelism per consumer group is capped by partition count; size partitions for peak throughput and future consumer scaling.

## 4. Required Inputs / Dữ liệu đầu vào

| Input Field | Requirement & Format |
| :--- | :--- |
| **Broker Engine** | Apache Kafka (MSK/Confluent/Strimzi) or RabbitMQ (Quorum/Classic queues). |
| **Throughput & Ordering** | Peak messages/sec, average payload size, and ordering key requirements (e.g., user_id). |
| **Delivery & Retry SLA** | Acceptable processing latency, retry backoff schedule, and max retry attempts. |
| **Retention & Storage** | Topic retention hours/bytes, replication factor, and min.insync.replicas. |

**Sample JSON Payload (`input.json`):**
```json
{
  "Broker Engine": "<Apache Kafka (MSK/Confluent/Strimzi) or RabbitMQ>",
  "Throughput & Ordering": "<Peak messages/sec, average payload size, and ord>",
  "Delivery & Retry SLA": "<Acceptable processing latency, retry backoff sch>",
  "Retention & Storage": "<Topic retention hours/bytes, replication factor,>"
}
```

## 5. Step-by-Step Workflow / Quy trình thực hiện từng bước

### Step 1: Size Topics, Partitions, and Replication
  - Set Kafka replication.factor=3 and min.insync.replicas=2 with producer acks=all for durability (or RabbitMQ Quorum Queues).
  - Choose partition count >= max expected consumer instances and choose a well-distributed partition key to avoid hot partitions.

### Step 2: Configure Consumer Concurrency and Backpressure
  - Tune max.poll.records / max.poll.interval.ms (Kafka) or prefetch_count (RabbitMQ) so slow handlers do not trigger false consumer rebalances.
  - Commit offsets/acks only after durable processing completes.

### Step 3: Implement Tiered Retries and Dead Letter Queues
  - Distinguish transient errors (network timeout -> exponential backoff retry) from permanent errors (schema/validation -> immediate DLQ).
  - Attach diagnostic headers (error reason, original topic/partition, retry count, timestamp) to DLQ messages.

### Step 4: Build Safe DLQ Monitoring and Replay
  - Alert on DLQ message arrival and sustained consumer lag growth.
  - Provide a documented, idempotent DLQ replay script or tool with rate limiting.

### Step 5: Load-Test Rebalances and Poison-Pill Handling
  - Inject malformed payloads to verify they land in the DLQ after N retries without stalling healthy messages.
  - Kill a consumer pod mid-batch and verify graceful rebalance and zero lost messages.

## 6. Rules, Formulas & Guardrails / Quy tắc & Định mức kiểm soát

- Kafka durability triad: replication.factor >= 3, min.insync.replicas = 2, producer acks = all.
- RabbitMQ prefetch rule: never leave prefetch_count = 0 (unlimited) in production; start with 10-50 per worker.
- Kafka max consumers in one group <= number of partitions; extra consumers sit idle.

## 7. Common Pitfalls & Verification Checklist / Lỗi thường gặp & Checklist nghiệm thu

### Common Pitfalls to Avoid
- [!] Doing synchronous slow HTTP calls inside a Kafka poll loop exceeding max.poll.interval.ms, causing endless rebalance storms.
- [!] Requeueing a poison-pill message back to the head of a RabbitMQ queue in an infinite tight loop, burning 100% CPU.
- [!] Using a low-cardinality partition key (e.g., country or boolean), overloading 1 partition while 11 others sit empty.

### Verification Checklist
- [ ] Topic/queue configuration with durability settings and partition sizing rationale
- [ ] Tuned consumer prefetch/poll config and idempotency strategy
- [ ] Retry + Dead Letter Queue topology with diagnostic headers
- [ ] Consumer lag/DLQ alerts and tested DLQ replay procedure

## 8. Installation & Repository Layout / Hướng dẫn Cài đặt & Cấu trúc Kho

### Quick Install / Cài đặt nhanh
```bash
git clone https://github.com/vbc-official/dvo-message-broker-kafka-rabbitmq.git
```

- **Antigravity Plugin:** Copy this repository into `%USERPROFILE%\.gemini\config\plugins\dvo-message-broker-kafka-rabbitmq` (Windows) or `~/.gemini/config/plugins/dvo-message-broker-kafka-rabbitmq` (macOS/Linux).
- **Standalone Skill (Antigravity / Claude Code / Codex / Cursor / Gemini CLI):** Copy `skills/dvo-message-broker-kafka-rabbitmq/` into `.agents/skills/dvo-message-broker-kafka-rabbitmq` or `.claude/skills/dvo-message-broker-kafka-rabbitmq`.

### Repository Layout / Cấu trúc tệp
```text
dvo-message-broker-kafka-rabbitmq/
├── SKILL.md                              # Bilingual EN/VI agent instruction specification
├── skills/dvo-message-broker-kafka-rabbitmq/SKILL.md         # Plugin-compatible skill path
├── plugin.json                           # Antigravity plugin manifest
├── README.md                             # Bilingual EN/VI user & SEO guide
└── assets/icon.svg
```

## License / Giấy phép

MIT License - Copyright (c) 2026 Vietnam Enterprise Community Development Co., Ltd. (VBC).
