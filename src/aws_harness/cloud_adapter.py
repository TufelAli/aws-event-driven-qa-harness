from __future__ import annotations

from dataclasses import dataclass, field
import json
import os
from typing import Any, Callable


@dataclass
class SqsMessage:
    message_id: str
    body: str
    receive_count: int = 0


class DuplicateItemError(Exception):
    """Raised when DynamoDB conditional put fails due to existing key."""


class InMemoryAwsPipeline:
    """Deterministic in-memory AWS S3 + Lambda + SQS (with DLQ) + DynamoDB harness.

    Mirrors LocalStack/AWS semantics so event-driven QA suites run locally
    without external credentials while sharing the exact handler contract.
    """

    def __init__(self, max_receive_count: int = 3) -> None:
        self.max_receive_count = max_receive_count
        self.s3_objects: dict[tuple[str, str], str] = {}
        self.s3_triggers: dict[str, Callable[[dict[str, Any]], dict[str, Any]]] = {}
        self.queues: dict[str, list[SqsMessage]] = {}
        self.dlq_bindings: dict[str, str] = {}
        self.tables: dict[str, dict[str, dict[str, Any]]] = {}
        self.dlq_reasons: list[dict[str, Any]] = []
        self._msg_seq = 0

    def create_bucket(self, bucket: str) -> None:
        self.s3_triggers.setdefault(bucket, None)  # type: ignore[arg-type]

    def attach_s3_lambda_trigger(
        self, bucket: str, handler_fn: Callable[[dict[str, Any]], dict[str, Any]]
    ) -> None:
        self.s3_triggers[bucket] = handler_fn

    def create_queue(self, name: str, dlq_name: str | None = None) -> None:
        self.queues.setdefault(name, [])
        if dlq_name:
            self.queues.setdefault(dlq_name, [])
            self.dlq_bindings[name] = dlq_name

    def create_table(self, name: str) -> None:
        self.tables.setdefault(name, {})

    def put_object(self, bucket: str, key: str, body: str) -> dict[str, Any] | None:
        self.s3_objects[(bucket, key)] = body
        handler_fn = self.s3_triggers.get(bucket)
        if handler_fn is None:
            return None
        event = {
            "Records": [
                {
                    "eventSource": "aws:s3",
                    "eventName": "ObjectCreated:Put",
                    "s3": {
                        "bucket": {"name": bucket},
                        "object": {"key": key, "size": len(body.encode("utf-8"))},
                    },
                }
            ]
        }
        return handler_fn(event)

    def get_object(self, bucket: str, key: str) -> str:
        return self.s3_objects[(bucket, key)]

    def send_message(self, queue_name: str, payload: dict[str, Any]) -> str:
        self._msg_seq += 1
        msg_id = f"msg-{self._msg_seq:04d}"
        self.queues.setdefault(queue_name, []).append(
            SqsMessage(message_id=msg_id, body=json.dumps(payload))
        )
        return msg_id

    def consume_with_redrive(
        self, queue_name: str, consumer_fn: Callable[[dict[str, Any]], None]
    ) -> dict[str, int]:
        """Process queue messages; simulate SQS visibility timeout & DLQ redrive."""
        queue = self.queues.setdefault(queue_name, [])
        processed = 0
        moved_to_dlq = 0

        remaining: list[SqsMessage] = []
        for msg in queue:
            payload = json.loads(msg.body)
            attempts = msg.receive_count
            settled = False
            while attempts < self.max_receive_count and not settled:
                attempts += 1
                msg.receive_count = attempts
                try:
                    consumer_fn(payload)
                    processed += 1
                    settled = True
                except Exception as exc:
                    if attempts >= self.max_receive_count:
                        dlq_name = self.dlq_bindings.get(queue_name)
                        if dlq_name:
                            self.queues[dlq_name].append(msg)
                            self.dlq_reasons.append(
                                {
                                    "message_id": msg.message_id,
                                    "error": str(exc),
                                    "receive_count": attempts,
                                }
                            )
                            moved_to_dlq += 1
                        else:
                            remaining.append(msg)
        self.queues[queue_name] = remaining
        return {"processed": processed, "moved_to_dlq": moved_to_dlq}

    def put_item_if_absent(self, table_name: str, key: str, item: dict[str, Any]) -> None:
        table = self.tables.setdefault(table_name, {})
        if key in table:
            raise DuplicateItemError(f"Duplicate idempotency key: {key}")
        table[key] = dict(item)


def build_boto3_clients(endpoint_url: str | None = None) -> dict[str, Any]:
    """Build real boto3 clients targeting LocalStack or AWS when installed."""
    import boto3  # type: ignore[import-not-found]

    url = endpoint_url or os.getenv("AWS_ENDPOINT_URL")
    region = os.getenv("AWS_DEFAULT_REGION", "us-east-1")
    kwargs: dict[str, Any] = {"region_name": region}
    if url:
        kwargs["endpoint_url"] = url
    return {
        "s3": boto3.client("s3", **kwargs),
        "sqs": boto3.client("sqs", **kwargs),
        "dynamodb": boto3.client("dynamodb", **kwargs),
    }
