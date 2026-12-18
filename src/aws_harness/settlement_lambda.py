from __future__ import annotations

from decimal import Decimal
import json
from typing import Any

from aws_harness.cloud_adapter import DuplicateItemError, InMemoryAwsPipeline

ALLOWED_CURRENCIES = frozenset({"USD", "EUR", "GBP", "AED", "INR"})


class SettlementValidationError(ValueError):
    """Raised when an incoming settlement batch fails schema or ledger rules."""


def validate_batch(payload: dict[str, Any]) -> list[dict[str, Any]]:
    batch_id = payload.get("batch_id")
    if not isinstance(batch_id, str) or not batch_id.strip():
        raise SettlementValidationError("batch_id is required")

    items = payload.get("transactions")
    if not isinstance(items, list) or not items:
        raise SettlementValidationError("transactions must be a non-empty list")

    declared_total = Decimal(str(payload.get("declared_total", "0")))
    computed_total = Decimal("0")
    normalized: list[dict[str, Any]] = []

    for idx, tx in enumerate(items):
        if not isinstance(tx, dict):
            raise SettlementValidationError(f"transaction[{idx}] must be an object")
        tx_id = tx.get("tx_id")
        currency = tx.get("currency")
        if not isinstance(tx_id, str) or not tx_id.strip():
            raise SettlementValidationError(f"transaction[{idx}] missing tx_id")
        if currency not in ALLOWED_CURRENCIES:
            raise SettlementValidationError(f"Unsupported currency: {currency}")

        try:
            amount = Decimal(str(tx.get("amount")))
        except Exception as exc:
            raise SettlementValidationError(f"Invalid amount on {tx_id}") from exc
        if amount <= Decimal("0"):
            raise SettlementValidationError(f"Amount must be > 0 for {tx_id}")

        computed_total += amount
        normalized.append(
            {
                "batch_id": batch_id,
                "tx_id": tx_id,
                "currency": currency,
                "amount": str(amount),
            }
        )

    if computed_total != declared_total:
        raise SettlementValidationError(
            f"Checksum mismatch: computed={computed_total}, declared={declared_total}"
        )
    return normalized


def handle_s3_event(
    event: dict[str, Any],
    runtime: InMemoryAwsPipeline,
    idempotency_table: str = "settlement-idempotency-qa",
    target_queue: str = "settlement-events-qa",
) -> dict[str, Any]:
    """AWS Lambda entrypoint triggered by S3 ObjectCreated events."""
    records = event.get("Records", [])
    results: list[dict[str, Any]] = []

    for rec in records:
        bucket = rec["s3"]["bucket"]["name"]
        key = rec["s3"]["object"]["key"]
        raw = runtime.get_object(bucket, key)
        payload = json.loads(raw)
        batch_id = str(payload.get("batch_id", key))

        try:
            runtime.put_item_if_absent(
                idempotency_table,
                batch_id,
                {"batch_id": batch_id, "s3_key": key, "status": "RECEIVED"},
            )
        except DuplicateItemError:
            results.append({"batch_id": batch_id, "status": "DUPLICATE_SKIPPED"})
            continue

        try:
            normalized = validate_batch(payload)
        except SettlementValidationError as exc:
            runtime.tables[idempotency_table][batch_id]["status"] = "REJECTED"
            # Route poison/corrupt payload into SQS so redrive attempts + DLQ policy run deterministically
            runtime.send_message(
                target_queue,
                {"batch_id": batch_id, "valid": False, "reason": str(exc)},
            )
            results.append({"batch_id": batch_id, "status": "SENT_TO_RETRY", "error": str(exc)})
            continue

        for item in normalized:
            runtime.send_message(target_queue, {**item, "valid": True})
        runtime.tables[idempotency_table][batch_id]["status"] = "QUEUED"
        results.append({"batch_id": batch_id, "status": "QUEUED", "count": len(normalized)})

    return {"statusCode": 200, "results": results}
