"""
FinStream — High-Throughput Financial Event Producer
Ingests 10K+ events/sec via Kafka with Avro serialization, idempotency,
and schema-registry-backed validation.
"""
import asyncio
import json
import logging
import os
import random
import time
import uuid
from dataclasses import dataclass, asdict
from datetime import datetime, timezone
from typing import Optional

from confluent_kafka import Producer, KafkaException
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import SerializationContext, MessageField

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s"
)
logger = logging.getLogger("finstream.producer")

# ──────────────────────────────────────────────
# CONFIG
# ──────────────────────────────────────────────
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
SCHEMA_REGISTRY_URL     = os.getenv("SCHEMA_REGISTRY_URL", "http://localhost:8081")
TOPIC_TRANSACTIONS      = "finstream.transactions.raw"
TOPIC_MARKET_DATA       = "finstream.market_data.raw"
TOPIC_RISK_EVENTS       = "finstream.risk_events.raw"

TRANSACTION_SCHEMA = """
{
  "type": "record",
  "name": "FinancialTransaction",
  "namespace": "com.finstream.events",
  "fields": [
    {"name": "transaction_id",   "type": "string"},
    {"name": "user_id",          "type": "string"},
    {"name": "account_id",       "type": "string"},
    {"name": "merchant_id",      "type": "string"},
    {"name": "amount",           "type": "double"},
    {"name": "currency",         "type": "string"},
    {"name": "transaction_type", "type": {"type": "enum", "name": "TxnType",
      "symbols": ["PURCHASE", "TRANSFER", "WITHDRAWAL", "DEPOSIT", "REFUND"]}},
    {"name": "channel",          "type": {"type": "enum", "name": "Channel",
      "symbols": ["ONLINE", "POS", "ATM", "WIRE", "ACH"]}},
    {"name": "status",           "type": {"type": "enum", "name": "TxnStatus",
      "symbols": ["PENDING", "COMPLETED", "FAILED", "REVERSED"]}},
    {"name": "merchant_category", "type": "string"},
    {"name": "country_code",     "type": "string"},
    {"name": "ip_address",       "type": ["null", "string"], "default": null},
    {"name": "device_fingerprint","type": ["null", "string"], "default": null},
    {"name": "risk_score",       "type": ["null", "double"], "default": null},
    {"name": "event_timestamp",  "type": {"type": "long", "logicalType": "timestamp-millis"}},
    {"name": "kafka_ingestion_ts","type": {"type": "long", "logicalType": "timestamp-millis"}},
    {"name": "schema_version",   "type": "string", "default": "1.0"}
  ]
}
"""

# ──────────────────────────────────────────────
# DATA MODELS
# ──────────────────────────────────────────────
MERCHANT_CATEGORIES = [
    "GROCERY", "RESTAURANT", "GAS_STATION", "ELECTRONICS", "TRAVEL",
    "HEALTHCARE", "ENTERTAINMENT", "RETAIL", "SUBSCRIPTION", "FINANCIAL"
]
CURRENCIES    = ["USD", "EUR", "GBP", "INR", "JPY", "AUD", "CAD"]
COUNTRY_CODES = ["US", "GB", "DE", "IN", "JP", "AU", "CA", "FR", "SG", "AE"]
IP_PREFIXES   = ["192.168", "10.0", "172.16", "203.0", "198.51"]


def _generate_transaction() -> dict:
    """Generate a realistic synthetic financial transaction."""
    now_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
    amount = round(random.lognormvariate(3.5, 1.5), 2)  # realistic skew
    is_suspicious = random.random() < 0.02              # 2% flagged

    return {
        "transaction_id":    str(uuid.uuid4()),
        "user_id":           f"usr_{random.randint(1000, 99999):05d}",
        "account_id":        f"acc_{random.randint(10000, 999999):06d}",
        "merchant_id":       f"mch_{random.randint(100, 9999):04d}",
        "amount":            amount if not is_suspicious else amount * random.uniform(10, 50),
        "currency":          random.choice(CURRENCIES),
        "transaction_type":  random.choice(["PURCHASE", "TRANSFER", "WITHDRAWAL", "DEPOSIT", "REFUND"]),
        "channel":           random.choice(["ONLINE", "POS", "ATM", "WIRE", "ACH"]),
        "status":            random.choices(
                                 ["COMPLETED", "PENDING", "FAILED", "REVERSED"],
                                 weights=[85, 10, 4, 1])[0],
        "merchant_category": random.choice(MERCHANT_CATEGORIES),
        "country_code":      random.choice(COUNTRY_CODES),
        "ip_address":        f"{random.choice(IP_PREFIXES)}.{random.randint(1,255)}.{random.randint(1,255)}"
                             if random.random() > 0.1 else None,
        "device_fingerprint": str(uuid.uuid4()) if random.random() > 0.2 else None,
        "risk_score":        round(random.uniform(0.0, 1.0), 4) if is_suspicious else None,
        "event_timestamp":   now_ms,
        "kafka_ingestion_ts": now_ms,
        "schema_version":    "1.0",
    }


# ──────────────────────────────────────────────
# PRODUCER
# ──────────────────────────────────────────────
class FinStreamProducer:
    """
    Kafka producer optimised for 10K+ events/sec throughput.
    Uses batching, linger, and compression for maximum efficiency.
    """

    def __init__(self):
        self._schema_registry = SchemaRegistryClient({"url": SCHEMA_REGISTRY_URL})
        self._avro_serializer  = AvroSerializer(
            self._schema_registry,
            TRANSACTION_SCHEMA,
            lambda obj, ctx: obj,  # dict passthrough
        )
        self._producer = Producer({
            "bootstrap.servers":        KAFKA_BOOTSTRAP_SERVERS,
            "enable.idempotence":       True,           # exactly-once semantics
            "acks":                     "all",          # leader + replica acks
            "retries":                  5,
            "retry.backoff.ms":         200,
            "batch.size":               65536,          # 64KB batch
            "linger.ms":                5,              # 5ms linger for batching
            "compression.type":         "lz4",          # fast compression
            "queue.buffering.max.messages": 500000,
            "queue.buffering.max.kbytes":   131072,    # 128MB buffer
            "delivery.report.only.error": False,
            "client.id":                "finstream-producer-v1",
        })
        self._stats = {"produced": 0, "errors": 0, "start_time": time.time()}

    def _delivery_report(self, err, msg):
        if err:
            logger.error("Delivery failed | topic=%s partition=%s err=%s",
                         msg.topic(), msg.partition(), err)
            self._stats["errors"] += 1
        else:
            self._stats["produced"] += 1

    def produce_transaction(self, txn: dict):
        """Produce single transaction with Avro serialization."""
        try:
            key = txn["account_id"].encode("utf-8")   # partition by account
            value = self._avro_serializer(
                txn,
                SerializationContext(TOPIC_TRANSACTIONS, MessageField.VALUE)
            )
            self._producer.produce(
                topic=TOPIC_TRANSACTIONS,
                key=key,
                value=value,
                on_delivery=self._delivery_report
            )
            self._producer.poll(0)  # non-blocking, trigger callbacks
        except KafkaException as e:
            logger.error("Kafka produce error: %s", e)
            self._stats["errors"] += 1

    def run_load_test(self, target_eps: int = 10000, duration_sec: int = 60):
        """
        Continuous load test targeting `target_eps` events per second.
        Prints throughput stats every 5 seconds.
        """
        logger.info("Starting FinStream load test | target=%d eps | duration=%ds",
                    target_eps, duration_sec)
        interval   = 1.0 / target_eps
        end_time   = time.time() + duration_sec
        last_report = time.time()
        last_count  = 0

        while time.time() < end_time:
            t0  = time.time()
            txn = _generate_transaction()
            self.produce_transaction(txn)

            # report every 5s
            now = time.time()
            if now - last_report >= 5.0:
                current = self._stats["produced"]
                eps     = (current - last_count) / (now - last_report)
                logger.info("Throughput: %.0f eps | total=%d | errors=%d",
                            eps, current, self._stats["errors"])
                last_count  = current
                last_report = now

            # pace to target rate
            elapsed = time.time() - t0
            if elapsed < interval:
                time.sleep(interval - elapsed)

        self._producer.flush(timeout=30)
        elapsed_total = time.time() - self._stats["start_time"]
        logger.info(
            "Load test complete | produced=%d | errors=%d | avg_eps=%.0f",
            self._stats["produced"],
            self._stats["errors"],
            self._stats["produced"] / elapsed_total,
        )

    def flush(self):
        self._producer.flush(timeout=30)

    def close(self):
        self.flush()
        logger.info("Producer closed | final stats: %s", self._stats)


# ──────────────────────────────────────────────
# TOPIC INITIALISATION
# ──────────────────────────────────────────────
def create_topics():
    """Create all required Kafka topics with optimal partition/replication settings."""
    from confluent_kafka.admin import AdminClient, NewTopic

    admin = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS})
    topics = [
        NewTopic(TOPIC_TRANSACTIONS, num_partitions=6, replication_factor=1,
                 config={"retention.ms": "604800000",  # 7d
                         "segment.bytes": "536870912",  # 512MB
                         "compression.type": "lz4"}),
        NewTopic(TOPIC_MARKET_DATA,  num_partitions=3, replication_factor=1,
                 config={"retention.ms": "86400000"}),  # 1d
        NewTopic(TOPIC_RISK_EVENTS,  num_partitions=3, replication_factor=1,
                 config={"retention.ms": "2592000000"}),  # 30d
        # DLQ topics
        NewTopic(f"{TOPIC_TRANSACTIONS}.dlq", num_partitions=1, replication_factor=1),
        NewTopic(f"{TOPIC_MARKET_DATA}.dlq",  num_partitions=1, replication_factor=1),
    ]
    futures = admin.create_topics(topics)
    for topic, future in futures.items():
        try:
            future.result()
            logger.info("Topic created: %s", topic)
        except Exception as e:
            if "already exists" in str(e).lower():
                logger.info("Topic exists: %s", topic)
            else:
                logger.error("Topic creation failed for %s: %s", topic, e)


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser(description="FinStream Kafka Producer")
    parser.add_argument("--mode",     choices=["load-test", "single", "init-topics"], default="load-test")
    parser.add_argument("--eps",      type=int, default=10000, help="Events per second for load test")
    parser.add_argument("--duration", type=int, default=60,    help="Duration in seconds")
    args = parser.parse_args()

    if args.mode == "init-topics":
        create_topics()
    elif args.mode == "single":
        p = FinStreamProducer()
        txn = _generate_transaction()
        p.produce_transaction(txn)
        p.close()
        print(json.dumps(txn, indent=2, default=str))
    else:
        create_topics()
        p = FinStreamProducer()
        try:
            p.run_load_test(target_eps=args.eps, duration_sec=args.duration)
        finally:
            p.close()
