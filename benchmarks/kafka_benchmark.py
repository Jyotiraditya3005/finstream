"""
FinStream — Kafka Throughput Benchmark (Locust)
Measures producer throughput, latency percentiles, and consumer lag.
Run: locust -f benchmarks/kafka_benchmark.py --headless -u 10 -r 2 -t 60s
"""
import json
import os
import time
import uuid
import random
import logging
from datetime import datetime, timezone

from locust import User, task, events, constant
from confluent_kafka import Producer, Consumer, KafkaException
from confluent_kafka.admin import AdminClient

logger = logging.getLogger("finstream.benchmark")

KAFKA_BOOTSTRAP    = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC_TRANSACTIONS = "finstream.transactions.raw"

CURRENCIES    = ["USD", "EUR", "GBP", "INR", "JPY"]
CATEGORIES    = ["GROCERY", "RETAIL", "TRAVEL", "ELECTRONICS", "FINANCIAL"]
TXN_TYPES     = ["PURCHASE", "TRANSFER", "WITHDRAWAL", "DEPOSIT", "REFUND"]
CHANNELS      = ["ONLINE", "POS", "ATM", "WIRE", "ACH"]
COUNTRY_CODES = ["US", "GB", "IN", "DE", "AU"]


def _make_event() -> bytes:
    now_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
    return json.dumps({
        "transaction_id":    str(uuid.uuid4()),
        "user_id":           f"usr_{random.randint(1000, 99999):05d}",
        "account_id":        f"acc_{random.randint(10000, 999999):06d}",
        "merchant_id":       f"mch_{random.randint(100, 9999):04d}",
        "amount":            round(random.lognormvariate(3.5, 1.5), 2),
        "currency":          random.choice(CURRENCIES),
        "transaction_type":  random.choice(TXN_TYPES),
        "channel":           random.choice(CHANNELS),
        "status":            "PENDING",
        "merchant_category": random.choice(CATEGORIES),
        "country_code":      random.choice(COUNTRY_CODES),
        "event_timestamp":   now_ms,
        "kafka_ingestion_ts":now_ms,
        "schema_version":    "1.0",
    }).encode("utf-8")


# ──────────────────────────────────────────────
# LOCUST USER
# ──────────────────────────────────────────────
class KafkaProducerUser(User):
    """
    Simulates a high-throughput financial event producer.
    Each user produces events as fast as possible.
    Metrics reported to Locust's built-in stats engine.
    """
    wait_time = constant(0)   # no wait — max throughput

    def on_start(self):
        self._producer = Producer({
            "bootstrap.servers":           KAFKA_BOOTSTRAP,
            "enable.idempotence":          True,
            "acks":                        "all",
            "batch.size":                  65536,
            "linger.ms":                   5,
            "compression.type":            "lz4",
            "queue.buffering.max.messages":500000,
            "client.id":                   f"locust-producer-{uuid.uuid4().hex[:8]}",
        })
        self._errors   = 0
        self._produced = 0

    def on_stop(self):
        self._producer.flush(timeout=10)

    def _delivery_cb(self, err, msg):
        if err:
            self._errors += 1
            events.request.fire(
                request_type="kafka",
                name="produce_transaction",
                response_time=0,
                response_length=0,
                exception=err,
            )

    @task
    def produce_event(self):
        payload   = _make_event()
        start     = time.perf_counter()
        try:
            self._producer.produce(
                topic=TOPIC_TRANSACTIONS,
                value=payload,
                key=f"acc_{random.randint(10000,999999):06d}".encode(),
                on_delivery=self._delivery_cb,
            )
            self._producer.poll(0)
            elapsed_ms = (time.perf_counter() - start) * 1000
            self._produced += 1

            events.request.fire(
                request_type="kafka",
                name="produce_transaction",
                response_time=elapsed_ms,
                response_length=len(payload),
                exception=None,
            )
        except KafkaException as e:
            elapsed_ms = (time.perf_counter() - start) * 1000
            events.request.fire(
                request_type="kafka",
                name="produce_transaction",
                response_time=elapsed_ms,
                response_length=0,
                exception=e,
            )


# ──────────────────────────────────────────────
# CONSUMER LAG MONITOR
# ──────────────────────────────────────────────
class ConsumerLagMonitor:
    """
    Polls Kafka consumer group lag every 5 seconds.
    Reports via Locust events for dashboard visibility.
    """
    def __init__(self, group_id: str = "finstream-spark-bronze"):
        self._admin  = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP})
        self._group  = group_id
        self._running = False

    def start(self):
        import threading
        self._running = True
        t = threading.Thread(target=self._poll_loop, daemon=True)
        t.start()

    def stop(self):
        self._running = False

    def _poll_loop(self):
        while self._running:
            try:
                lag = self._get_lag()
                logger.info("Consumer lag | group=%s | total_lag=%d", self._group, lag)
                events.request.fire(
                    request_type="consumer_lag",
                    name=f"group/{self._group}",
                    response_time=lag,
                    response_length=0,
                    exception=None,
                )
            except Exception as e:
                logger.warning("Lag poll failed: %s", e)
            time.sleep(5)

    def _get_lag(self) -> int:
        topics     = self._admin.list_topics(timeout=5)
        total_lag  = 0
        consumer   = Consumer({
            "bootstrap.servers": KAFKA_BOOTSTRAP,
            "group.id":          self._group,
        })
        try:
            partitions = topics.topics.get(TOPIC_TRANSACTIONS)
            if not partitions:
                return 0
            for pid in partitions.partitions:
                from confluent_kafka import TopicPartition
                tp         = TopicPartition(TOPIC_TRANSACTIONS, pid)
                lo, hi     = consumer.get_watermark_offsets(tp, timeout=5)
                committed  = consumer.committed([tp], timeout=5)
                offset     = committed[0].offset if committed[0].offset >= 0 else lo
                total_lag += max(0, hi - offset)
        finally:
            consumer.close()
        return total_lag


# ──────────────────────────────────────────────
# STANDALONE BENCHMARK (no Locust)
# ──────────────────────────────────────────────
def run_standalone_benchmark(target_eps: int = 10000, duration_sec: int = 60):
    """
    Run benchmark without Locust — prints throughput table every 5s.
    Stores results to benchmark_results.json.
    """
    print(f"\n{'='*60}")
    print(f"FinStream Kafka Throughput Benchmark")
    print(f"Target: {target_eps:,} eps | Duration: {duration_sec}s")
    print(f"{'='*60}\n")

    producer = Producer({
        "bootstrap.servers":    KAFKA_BOOTSTRAP,
        "enable.idempotence":   True,
        "acks":                 "all",
        "batch.size":           65536,
        "linger.ms":            5,
        "compression.type":     "lz4",
        "client.id":            "finstream-benchmark",
    })

    stats = {
        "total_produced": 0,
        "total_errors":   0,
        "latencies_ms":   [],
        "windows":        [],
    }

    def delivery_cb(err, msg):
        if err:
            stats["total_errors"] += 1
        else:
            stats["total_produced"] += 1

    interval     = 1.0 / target_eps
    end_time     = time.time() + duration_sec
    window_start = time.time()
    window_count = 0

    print(f"{'Time':>6} | {'EPS':>8} | {'Total':>10} | {'Errors':>6} | {'Avg Lat':>8}")
    print("-" * 55)

    while time.time() < end_time:
        t0      = time.perf_counter()
        payload = _make_event()

        producer.produce(
            topic=TOPIC_TRANSACTIONS,
            value=payload,
            key=f"acc_{random.randint(10000,999999):06d}".encode(),
            on_delivery=delivery_cb,
        )
        producer.poll(0)
        window_count += 1

        elapsed_ms = (time.perf_counter() - t0) * 1000
        stats["latencies_ms"].append(elapsed_ms)

        now = time.time()
        if now - window_start >= 5.0:
            window_eps = window_count / (now - window_start)
            avg_lat    = sum(stats["latencies_ms"][-window_count:]) / max(window_count, 1)
            elapsed    = now - (end_time - duration_sec)
            stats["windows"].append({
                "elapsed_sec": round(elapsed, 1),
                "eps":         round(window_eps, 0),
                "avg_lat_ms":  round(avg_lat, 3),
            })
            print(f"{elapsed:>5.0f}s | {window_eps:>8,.0f} | "
                  f"{stats['total_produced']:>10,} | "
                  f"{stats['total_errors']:>6} | {avg_lat:>7.2f}ms")
            window_start = now
            window_count = 0

        sleep_t = interval - (time.perf_counter() - t0)
        if sleep_t > 0:
            time.sleep(sleep_t)

    producer.flush(timeout=30)

    # Final summary
    lats     = sorted(stats["latencies_ms"])
    n        = len(lats)
    summary  = {
        "target_eps":    target_eps,
        "duration_sec":  duration_sec,
        "total_produced":stats["total_produced"],
        "total_errors":  stats["total_errors"],
        "avg_eps":       round(stats["total_produced"] / duration_sec, 1),
        "p50_ms":        round(lats[int(n * 0.50)], 3) if n else 0,
        "p95_ms":        round(lats[int(n * 0.95)], 3) if n else 0,
        "p99_ms":        round(lats[int(n * 0.99)], 3) if n else 0,
        "windows":       stats["windows"],
    }

    print(f"\n{'='*60}")
    print(f"RESULTS:")
    print(f"  Total produced : {summary['total_produced']:,}")
    print(f"  Total errors   : {summary['total_errors']}")
    print(f"  Avg throughput : {summary['avg_eps']:,.1f} eps")
    print(f"  Latency p50    : {summary['p50_ms']}ms")
    print(f"  Latency p95    : {summary['p95_ms']}ms")
    print(f"  Latency p99    : {summary['p99_ms']}ms")
    print(f"{'='*60}\n")

    with open("benchmark_results.json", "w") as f:
        json.dump(summary, f, indent=2)
    print("Results saved to benchmark_results.json")
    return summary


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument("--eps",      type=int, default=10000)
    parser.add_argument("--duration", type=int, default=60)
    args = parser.parse_args()
    run_standalone_benchmark(args.eps, args.duration)
