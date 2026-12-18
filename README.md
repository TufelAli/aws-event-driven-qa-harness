# AWS Event-Driven QA Harness

End-to-end event-driven **S3 -> Lambda -> SQS (+ Dead-Letter Queue) -> DynamoDB Idempotency** verification harness built in Python (`unittest` / `pytest`), backed by an AWS CloudFormation stack and LocalStack Docker Compose definition.

## Architecture

```text
S3 ObjectCreated (.json settlement batch)
   └──> AWS Lambda (validate_batch + conditional DynamoDB idempotency put)
           ├── Valid batch   ──> SQS settlement-events ──> Ledger Consumer (SETTLED)
           ├── Replay batch  ──> DUPLICATE_SKIPPED (zero double settlement)
           └── Corrupt batch ──> SQS Redrive (maxReceiveCount=3) ──> settlement-dlq
```

## Key Verification Scenarios
- **Happy Path Propagation:** S3 object drop triggers Lambda normalization and SQS settlement delivery.
- **Batch Idempotency:** Duplicate S3 deliveries with the same `batch_id` are deduplicated before queuing.
- **DLQ Redrive Enforcement:** Poison records (unsupported currencies, checksum mismatches, negative amounts) exhaust `maxReceiveCount=3` and land cleanly in the Dead-Letter Queue.
- **CloudFormation Guardrails:** Asserts S3 public access blocks, SQS `RedrivePolicy`, and DynamoDB `PAY_PER_REQUEST` table schema in `infra/cloudformation/event-pipeline.yaml`.

## Quick Start

```bash
# Run standalone event-driven QA harness (zero external dependencies)
python -m unittest discover -s tests -v

# Optional: spin up LocalStack S3/Lambda/SQS/DynamoDB
docker compose -f docker-compose.localstack.yml up -d
```

## Author
**Tufel Ali Qureshi** — AWS Certified Solutions Architect – Associate · SDET  
GitHub: https://github.com/TufelAli
