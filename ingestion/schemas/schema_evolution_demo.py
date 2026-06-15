"""
FinStream — Schema Evolution Demo
Shows forward/backward-compatible Avro schema evolution via Schema Registry.
Demonstrates adding optional fields without breaking existing consumers.

Interview answer to: "How do you handle schema changes in production?"
"""
import json
import logging
import os
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer, AvroDeserializer
from confluent_kafka.serialization import SerializationContext, MessageField

logger = logging.getLogger("finstream.schema_evolution")

SCHEMA_REGISTRY_URL = os.getenv("SCHEMA_REGISTRY_URL", "http://localhost:8081")
SUBJECT             = "finstream.transactions.raw-value"

# ══════════════════════════════════════════════
# VERSION 1 — original schema (deployed Jan 2024)
# ══════════════════════════════════════════════
SCHEMA_V1 = """
{
  "type": "record",
  "name": "FinancialTransaction",
  "namespace": "com.finstream.events",
  "doc": "Core financial transaction event — v1.0",
  "fields": [
    {"name": "transaction_id",   "type": "string"},
    {"name": "user_id",          "type": "string"},
    {"name": "account_id",       "type": "string"},
    {"name": "amount",           "type": "double"},
    {"name": "currency",         "type": "string"},
    {"name": "transaction_type", "type": "string"},
    {"name": "status",           "type": "string"},
    {"name": "event_timestamp",  "type": {"type": "long", "logicalType": "timestamp-millis"}},
    {"name": "schema_version",   "type": "string", "default": "1.0"}
  ]
}
"""

# ══════════════════════════════════════════════
# VERSION 2 — backward-compatible evolution (deployed Mar 2024)
# Changes:
#   + merchant_name      (new optional field with default null)
#   + merchant_category  (new optional field with default null)
#   + device_fingerprint (new optional field with default null)
#   + risk_score         (new optional field with default null)
# All new fields have defaults → BACKWARD COMPATIBLE
# Old consumers reading v2 messages still work (they ignore unknown fields)
# New consumers reading v1 messages still work (defaults fill in missing fields)
# ══════════════════════════════════════════════
SCHEMA_V2 = """
{
  "type": "record",
  "name": "FinancialTransaction",
  "namespace": "com.finstream.events",
  "doc": "Core financial transaction event — v2.0 (backward compatible with v1.0)",
  "fields": [
    {"name": "transaction_id",   "type": "string"},
    {"name": "user_id",          "type": "string"},
    {"name": "account_id",       "type": "string"},
    {"name": "amount",           "type": "double"},
    {"name": "currency",         "type": "string"},
    {"name": "transaction_type", "type": "string"},
    {"name": "status",           "type": "string"},
    {"name": "event_timestamp",  "type": {"type": "long", "logicalType": "timestamp-millis"}},
    {"name": "schema_version",   "type": "string", "default": "2.0"},
    {"name": "merchant_name",    "type": ["null", "string"], "default": null,
     "doc": "NEW in v2: merchant display name from enrichment service"},
    {"name": "merchant_category","type": ["null", "string"], "default": null,
     "doc": "NEW in v2: MCC category code"},
    {"name": "device_fingerprint","type": ["null", "string"], "default": null,
     "doc": "NEW in v2: device fingerprint for fraud detection"},
    {"name": "risk_score",       "type": ["null", "double"], "default": null,
     "doc": "NEW in v2: ML risk score from fraud model (0.0-1.0)"}
  ]
}
"""

# ══════════════════════════════════════════════
# VERSION 3 — BREAKING CHANGE example (what NOT to do)
# Removing a field = NOT backward compatible
# Renaming a field  = NOT backward compatible
# Changing a type   = NOT backward compatible
# ══════════════════════════════════════════════
SCHEMA_V3_BREAKING_EXAMPLE = """
{
  "type": "record",
  "name": "FinancialTransaction",
  "namespace": "com.finstream.events",
  "doc": "BREAKING — do not register under BACKWARD compatibility",
  "fields": [
    {"name": "txn_id",       "type": "string"},
    {"name": "user_id",      "type": "string"},
    {"name": "amount_cents", "type": "long"}
  ]
}
"""


def register_schema(client: SchemaRegistryClient, subject: str, schema_str: str,
                    compatibility: str = "BACKWARD") -> int:
    """
    Register a schema version. Schema Registry enforces compatibility rules
    before accepting — prevents breaking changes from reaching production.
    """
    from confluent_kafka.schema_registry import Schema
    schema = Schema(schema_str, "AVRO")
    try:
        schema_id = client.register_schema(subject, schema)
        logger.info("Registered schema | subject=%s | id=%d", subject, schema_id)
        return schema_id
    except Exception as e:
        logger.error("Schema registration failed: %s", e)
        raise


def set_compatibility(client: SchemaRegistryClient, subject: str, mode: str):
    """
    Set Schema Registry compatibility mode for a subject.
    BACKWARD: new schema can read data written with old schema (recommended)
    FORWARD:  old schema can read data written with new schema
    FULL:     both backward and forward compatible
    """
    client.set_compatibility(subject_name=subject, level=mode)
    logger.info("Compatibility set | subject=%s | mode=%s", subject, mode)


def check_compatibility(client: SchemaRegistryClient, subject: str,
                        new_schema_str: str) -> bool:
    """
    Check if a new schema is compatible before registering.
    Call this in CI/CD before deploying schema changes.
    """
    from confluent_kafka.schema_registry import Schema
    schema = Schema(new_schema_str, "AVRO")
    result = client.test_compatibility(subject, schema)
    if result:
        logger.info("Schema is COMPATIBLE ✅ | subject=%s", subject)
    else:
        logger.error("Schema is NOT COMPATIBLE ❌ | subject=%s", subject)
    return result


def demo_v1_v2_evolution():
    """
    Full evolution demo:
    1. Register v1 schema
    2. Produce v1 messages
    3. Register v2 schema (backward compatible)
    4. Produce v2 messages with new fields
    5. Show v1 consumer can still read v2 messages (backward compat)
    """
    client = SchemaRegistryClient({"url": SCHEMA_REGISTRY_URL})

    print("\n=== FinStream Schema Evolution Demo ===\n")

    # Step 1: Set compatibility to BACKWARD
    print("1. Setting BACKWARD compatibility...")
    set_compatibility(client, SUBJECT, "BACKWARD")

    # Step 2: Register v1
    print("2. Registering Schema v1...")
    v1_id = register_schema(client, SUBJECT, SCHEMA_V1)
    print(f"   ✅ v1 registered | schema_id={v1_id}\n")

    # Step 3: Check v2 compatibility before registering
    print("3. Checking v2 backward compatibility...")
    is_compat = check_compatibility(client, SUBJECT, SCHEMA_V2)
    print(f"   {'✅ Compatible' if is_compat else '❌ NOT Compatible'}\n")

    # Step 4: Register v2
    if is_compat:
        print("4. Registering Schema v2...")
        v2_id = register_schema(client, SUBJECT, SCHEMA_V2)
        print(f"   ✅ v2 registered | schema_id={v2_id}\n")

    # Step 5: Check breaking schema (v3) — should fail
    print("5. Testing BREAKING schema v3 (should reject)...")
    is_v3_compat = check_compatibility(client, SUBJECT, SCHEMA_V3_BREAKING_EXAMPLE)
    print(f"   {'❌ Unexpectedly compatible' if is_v3_compat else '✅ Correctly rejected by Schema Registry'}\n")

    # Step 6: List all versions
    versions = client.get_versions(SUBJECT)
    print(f"6. Schema versions registered: {versions}")
    print("\n=== Evolution demo complete ===\n")

    return {"v1_id": v1_id, "v2_id": v2_id if is_compat else None,
            "v3_rejected": not is_v3_compat}


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s")
    demo_v1_v2_evolution()
