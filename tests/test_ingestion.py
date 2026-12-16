"""KAN-5, KAN-8 et KAN-9. Tests du client Kafka sans broker ni accès réseau."""

from contextlib import redirect_stdout
import hashlib
from io import StringIO
import json
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from confluent_kafka import KafkaError, KafkaException

from dataops.iot import producer, topics
from dataops.iot.simulator import Simulator, encode_event


BROKER = "broker.invalid:9092"


def metadata(names, *, synchronized=True):
    partition = SimpleNamespace(id=0, leader=1, replicas=[1],
                                isrs=[1] if synchronized else [], error=None)
    return SimpleNamespace(
        topics={n: SimpleNamespace(error=None, partitions={0: partition}) for n in names},
        brokers={1: object()},
    )


def message(partition, offset, key, value):
    msg = Mock()
    msg.error.return_value = None
    msg.partition.return_value = partition
    msg.offset.return_value = offset
    msg.key.return_value = key
    msg.value.return_value = value
    return msg


class TopicsTest(unittest.TestCase):
    @patch.object(topics, "AdminClient")
    def test_create_missing_topics_only_then_repeat(self, client):
        admin = client.return_value
        ready = metadata(["raw_data", "processed_data", "anomalies", "other"])
        admin.list_topics.side_effect = [metadata(["raw_data", "other"]), ready, ready, ready]
        jobs = {"processed_data": Mock(), "anomalies": Mock()}
        admin.create_topics.return_value = jobs

        first = topics.ensure_topics(BROKER)
        second = topics.ensure_topics(BROKER)
        admin.create_topics.assert_called_once()
        requested = admin.create_topics.call_args.args[0]
        self.assertEqual({(r.topic, r.num_partitions, r.replication_factor) for r in requested},
                         {("processed_data", 1, 1), ("anomalies", 1, 1)})
        for job in jobs.values():
            job.result.assert_called_once()
        self.assertCountEqual(first["missing_before"], jobs.keys())
        self.assertEqual(second["missing_before"], [])
        self.assertEqual(set(second["topics"]), {"raw_data", "processed_data", "anomalies"})

    @patch.object(topics, "AdminClient")
    def test_check_only_never_creates_topics(self, client):
        admin = client.return_value
        admin.list_topics.return_value = metadata(["raw_data", "processed_data"])
        with self.assertRaisesRegex(RuntimeError, "anomalies"):
            topics.ensure_topics(BROKER, check_only=True)
        admin.list_topics.return_value = metadata(topics.TOPICS)
        self.assertTrue(topics.ensure_topics(BROKER, check_only=True)["ok"])
        admin.create_topics.assert_not_called()

    @patch.object(topics, "AdminClient")
    def test_missing_in_sync_replica_times_out(self, client):
        client.return_value.list_topics.return_value = metadata(topics.TOPICS, synchronized=False)
        with patch.object(topics.time, "monotonic", side_effect=[10, 40]):
            with self.assertRaises(TimeoutError):
                topics.ensure_topics(BROKER, check_only=True)


class IngestionTest(unittest.TestCase):
    def setUp(self):
        self.event = Simulator(seed=42).next_event()
        self.value = encode_event(self.event).encode("utf-8")
        self.key = self.event["sensor_id"].encode("utf-8")
        self.receipt = {"partition": 2, "offset": 41, "sensor_id": self.event["sensor_id"],
                        "sha256": hashlib.sha256(self.value).hexdigest()}

    def test_publish_key_payload_and_acknowledgment(self):
        sender = Mock()
        msg = message(2, 41, self.key, self.value)

        def flush(timeout):
            sender.produce.call_args.kwargs["on_delivery"](None, msg)
            return 0

        sender.flush.side_effect = flush
        with patch.object(producer.time, "perf_counter", side_effect=[1.0, 1.012]):
            ack = producer.send_one(sender, self.event)
        sender.produce.assert_called_once()
        args, kwargs = sender.produce.call_args
        self.assertEqual(args, ("raw_data",))
        self.assertEqual(kwargs["key"], self.key)
        self.assertEqual(json.loads(kwargs["value"]), self.event)
        self.assertEqual(ack, {**self.receipt, "ack_ms": 12.0})

    def test_invalid_input_and_negative_ack(self):
        sender = Mock()
        with self.assertRaises(ValueError):
            producer.send_one(sender, {**self.event, "status": None})
        sender.produce.assert_not_called()
        sender.produce.side_effect = lambda *a, **kw: kw["on_delivery"](
            KafkaError(KafkaError._MSG_TIMED_OUT), None
        )
        sender.flush.return_value = 0
        with self.assertRaises(KafkaException):
            producer.send_one(sender, self.event)
        sender.produce.assert_called_once()

    def test_command_stops_without_ack_and_skips_verification(self):
        argv = ["producer", "--count", "5", "--interval", "0", "--verify"]
        # Une file vide ne suffit pas si aucun accusé n'a été reçu.
        for pending in (0, 1):
            with self.subTest(pending=pending), patch("sys.argv", argv):
                output = StringIO()
                with patch.object(producer, "Producer") as factory, redirect_stdout(output), \
                        patch.object(producer, "Consumer") as reader:
                    factory.return_value.flush.return_value = pending
                    self.assertEqual(producer.main(), 1)
                stats = json.loads(output.getvalue())
                self.assertFalse(stats["ok"])
                self.assertEqual(stats["acknowledged"], 0)
                self.assertEqual(stats["publication_errors"], 1)
                factory.return_value.produce.assert_called_once()
                reader.assert_not_called()

    @patch.object(producer, "Consumer")
    def test_readback_uses_exact_offsets_without_committing(self, factory):
        reader = factory.return_value
        receipts = [self.receipt, {**self.receipt, "offset": 39}]
        reader.poll.side_effect = [
            None,
            message(2, 39, self.key, self.value),
            message(2, 40, b"other", b"ignored"),
            message(2, 41, self.key, self.value),
        ]
        self.assertEqual(producer.verify(BROKER, receipts), 2)
        self.assertFalse(factory.call_args.args[0]["enable.auto.commit"])
        assignments = reader.assign.call_args.args[0]
        self.assertEqual([(p.topic, p.partition, p.offset) for p in assignments],
                         [("raw_data", 2, 39)])
        reader.commit.assert_not_called()
        reader.close.assert_called_once()

    @patch.object(producer, "Consumer")
    def test_readback_rejects_duplicates_tampering_and_missing_offsets(self, factory):
        with self.assertRaises(ValueError):
            producer.verify(BROKER, [self.receipt, self.receipt])
        factory.assert_not_called()
        for key, value in [(b"CAP_999", self.value), (self.key, self.value + b" "), (self.key, None)]:
            with self.subTest(key=key, value=value):
                reader = factory.return_value = Mock()
                reader.poll.return_value = message(2, 41, key, value)
                with self.assertRaises(ValueError):
                    producer.verify(BROKER, [self.receipt])
                reader.close.assert_called_once()
        reader = factory.return_value = Mock()
        reader.poll.return_value = message(2, 42, self.key, self.value)
        with patch.object(producer.time, "monotonic", side_effect=[0, 0.1, 2]):
            with self.assertRaises(TimeoutError):
                producer.verify(BROKER, [self.receipt], timeout=1)
        reader.close.assert_called_once()

    def test_metrics_nearest_rank_and_empty_sample(self):
        acks = [{"ack_ms": n} for n in range(20, 0, -1)]
        stats = producer.metrics(acks, elapsed=4, errors=1)
        self.assertEqual(stats["acknowledged"], 20)
        self.assertEqual(stats["publication_errors"], 1)
        self.assertEqual(stats["mean_ack_ms"], 10.5)
        self.assertEqual(stats["p95_ack_ms"], 19)
        self.assertEqual(stats["messages_per_s"], 5)
        empty = producer.metrics([], elapsed=0, errors=1)
        for field in ("mean_ack_ms", "p95_ack_ms", "messages_per_s"):
            self.assertIsNone(empty[field])
