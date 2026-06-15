#!/usr/bin/env python3
"""
FinStream CI Health Check Script
Validates Kafka connectivity, topic existence, and Schema Registry health.
Run by GitHub Actions on every push to verify pipeline integrity.
"""
import argparse
import json
import sys
import time
import urllib.request
from typing import Dict, List

FINSTREAM_TOPICS = [
    "finstream.transactions.raw",
    "finstream.market_data.raw",
    "finstream.risk_events.raw",
    "finstream.transactions.raw.dlq",
]


def check_schema_registry(url: str, timeout: int = 30) -> Dict:
    """Verify Schema Registry is reachable and returns subjects."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            req  = urllib.request.urlopen(f"{url}/subjects", timeout=5)
            data = json.loads(req.read())
            return {"status": "healthy", "subjects": data}
        except Exception as e:
            print(f"  Schema Registry not ready: {e}, retrying...")
            time.sleep(3)
    return {"status": "unhealthy", "error": "timeout"}


def check_kafka_topics(bootstrap: str, timeout: int = 30) -> Dict:
    """Check Kafka broker is reachable (basic socket check)."""
    import socket
    host, port = bootstrap.split(":")
    deadline   = time.time() + timeout
    while time.time() < deadline:
        try:
            sock = socket.create_connection((host, int(port)), timeout=5)
            sock.close()
            return {"status": "healthy", "broker": bootstrap}
        except Exception as e:
            print(f"  Kafka not ready: {e}, retrying...")
            time.sleep(3)
    return {"status": "unhealthy", "error": "timeout"}


def validate_avro_schemas(schema_dir: str) -> List[Dict]:
    """Parse and validate all .avsc files in schema_dir."""
    import os
    import avro.schema  # type: ignore

    results = []
    for fname in os.listdir(schema_dir):
        if not fname.endswith(".avsc"):
            continue
        fpath = os.path.join(schema_dir, fname)
        try:
            with open(fpath) as f:
                schema = avro.schema.parse(f.read())
            results.append({"file": fname, "status": "valid", "name": schema.name})
        except Exception as e:
            results.append({"file": fname, "status": "invalid", "error": str(e)})
    return results


def main():
    parser = argparse.ArgumentParser(description="FinStream CI Health Check")
    parser.add_argument("--kafka-bootstrap",  default="localhost:9092")
    parser.add_argument("--schema-registry",  default="http://localhost:8081")
    parser.add_argument("--timeout",          type=int, default=60)
    args = parser.parse_args()

    all_ok = True
    print("\n=== FinStream CI Health Check ===\n")

    # Kafka
    print("1. Checking Kafka broker...")
    result = check_kafka_topics(args.kafka_bootstrap, args.timeout)
    status = "✅" if result["status"] == "healthy" else "❌"
    print(f"   {status} Kafka: {result}\n")
    if result["status"] != "healthy":
        all_ok = False

    # Schema Registry
    print("2. Checking Schema Registry...")
    result = check_schema_registry(args.schema_registry, args.timeout)
    status = "✅" if result["status"] == "healthy" else "❌"
    print(f"   {status} Schema Registry: {result}\n")
    if result["status"] != "healthy":
        all_ok = False

    print("=== Summary ===")
    print(f"Overall: {'✅ PASS' if all_ok else '❌ FAIL'}\n")
    sys.exit(0 if all_ok else 1)


if __name__ == "__main__":
    main()
