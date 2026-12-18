import json
from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from aws_harness.cloud_adapter import InMemoryAwsPipeline
from aws_harness.settlement_lambda import handle_s3_event


class TestEventDrivenPipeline(unittest.TestCase):
    def setUp(self) -> None:
        self.runtime = InMemoryAwsPipeline(max_receive_count=3)
        self.bucket = "tufel-settlement-ingress-qa"
        self.queue = "settlement-events-qa"
        self.dlq = "settlement-dlq-qa"
        self.table = "settlement-idempotency-qa"

        self.runtime.create_bucket(self.bucket)
        self.runtime.create_queue(self.queue, dlq_name=self.dlq)
        self.runtime.create_table(self.table)
        self.runtime.attach_s3_lambda_trigger(
            self.bucket,
            lambda event: handle_s3_event(event, self.runtime, self.table, self.queue),
        )
        self.settled_ledger: list[dict] = []

    def _ledger_consumer(self, message: dict) -> None:
        if not message.get("valid", False):
            raise ValueError(f"Corrupt settlement payload: {message.get('reason')}")
        self.settled_ledger.append(message)

    def test_s3_drop_triggers_lambda_sqs_and_ledger_settlement(self) -> None:
        batch = {
            "batch_id": "BATCH-20261218-01",
            "declared_total": "1500.50",
            "transactions": [
                {"tx_id": "TX-1", "currency": "USD", "amount": "1000.00"},
                {"tx_id": "TX-2", "currency": "USD", "amount": "500.50"},
            ],
        }
        lambda_resp = self.runtime.put_object(
            self.bucket, "inbound/batch-01.json", json.dumps(batch)
        )
        self.assertEqual(lambda_resp["results"][0]["status"], "QUEUED")
        self.assertEqual(lambda_resp["results"][0]["count"], 2)

        stats = self.runtime.consume_with_redrive(self.queue, self._ledger_consumer)
        self.assertEqual(stats, {"processed": 2, "moved_to_dlq": 0})
        self.assertEqual(len(self.settled_ledger), 2)
        self.assertEqual(len(self.runtime.queues[self.dlq]), 0)

    def test_duplicate_batch_is_deduplicated_via_idempotency_table(self) -> None:
        batch = {
            "batch_id": "BATCH-IDEMP-99",
            "declared_total": "250.00",
            "transactions": [{"tx_id": "TX-99", "currency": "EUR", "amount": "250.00"}],
        }
        first = self.runtime.put_object(self.bucket, "inbound/dup.json", json.dumps(batch))
        replay = self.runtime.put_object(self.bucket, "inbound/dup-retry.json", json.dumps(batch))

        self.assertEqual(first["results"][0]["status"], "QUEUED")
        self.assertEqual(replay["results"][0]["status"], "DUPLICATE_SKIPPED")

        self.runtime.consume_with_redrive(self.queue, self._ledger_consumer)
        self.assertEqual(len(self.settled_ledger), 1)

    def test_corrupt_payload_routes_to_dlq_after_max_receive_count(self) -> None:
        corrupt_batch = {
            "batch_id": "BATCH-POISON-01",
            "declared_total": "100.00",
            "transactions": [{"tx_id": "TX-BAD", "currency": "XXX", "amount": "-10"}],
        }
        lambda_resp = self.runtime.put_object(
            self.bucket, "inbound/poison.json", json.dumps(corrupt_batch)
        )
        self.assertEqual(lambda_resp["results"][0]["status"], "SENT_TO_RETRY")

        stats = self.runtime.consume_with_redrive(self.queue, self._ledger_consumer)
        self.assertEqual(stats, {"processed": 0, "moved_to_dlq": 1})
        self.assertEqual(len(self.runtime.queues[self.dlq]), 1)
        self.assertEqual(self.runtime.dlq_reasons[0]["receive_count"], 3)
        self.assertIn("Unsupported currency", self.runtime.dlq_reasons[0]["error"])

    def test_checksum_mismatch_rejected(self) -> None:
        bad_total = {
            "batch_id": "BATCH-MISMATCH-02",
            "declared_total": "999.00",
            "transactions": [{"tx_id": "TX-10", "currency": "GBP", "amount": "100.00"}],
        }
        resp = self.runtime.put_object(
            self.bucket, "inbound/mismatch.json", json.dumps(bad_total)
        )
        self.assertEqual(resp["results"][0]["status"], "SENT_TO_RETRY")
        self.assertIn("Checksum mismatch", resp["results"][0]["error"])

    def test_cloudformation_template_declares_dlq_redrive_and_s3_block(self) -> None:
        cfn_path = (
            Path(__file__).resolve().parents[1]
            / "infra"
            / "cloudformation"
            / "event-pipeline.yaml"
        )
        text = cfn_path.read_text(encoding="utf-8")
        for token in (
            "AWS::SQS::Queue",
            "AWS::DynamoDB::Table",
            "AWS::S3::Bucket",
            "RedrivePolicy:",
            "maxReceiveCount: 3",
            "RestrictPublicBuckets: true",
        ):
            self.assertIn(token, text)


if __name__ == "__main__":
    unittest.main()
