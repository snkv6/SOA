import json
import logging
import os
import threading

from confluent_kafka import Producer
from confluent_kafka.schema_registry import Schema, SchemaRegistryClient, topic_record_subject_name_strategy
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext

KAFKA_SERVERS = os.environ.get("KAFKA_SERVERS", "localhost:9092")
SCHEMA_REGISTRY_URL = os.environ.get("SCHEMA_REGISTRY_URL", "http://localhost:8081")
TOPIC = "warehouse-events"
SCHEMAS = {
    "PRODUCT_RECEIVED": "product_received_v1",
    "PRODUCT_SHIPPED": "product_shipped",
    "PRODUCT_MOVED": "product_moved",
    "PRODUCT_RESERVED": "product_reserved",
    "PRODUCT_RELEASED": "product_released",
    "INVENTORY_COUNTED": "inventory_counted",
    "ORDER_CREATED": "order_created",
    "ORDER_COMPLETED": "order_completed",
}

logger = logging.getLogger("kafka")

registry = SchemaRegistryClient({"url": SCHEMA_REGISTRY_URL})
schemas = {}
serializers = {}
for file in sorted(os.listdir("schemas")):
    name = file.removesuffix(".avsc")
    with open(f"schemas/{file}") as f:
        schema_str = f.read()
    record = json.loads(schema_str)
    schema = Schema(schema_str, "AVRO")
    schemas[name] = (f"{TOPIC}-{record['namespace']}.{record['name']}", schema)
    serializers[name] = AvroSerializer(registry, schema, conf={
        "auto.register.schemas": False,
        "subject.name.strategy": topic_record_subject_name_strategy,
    })

producer = Producer({
    "bootstrap.servers": KAFKA_SERVERS,
    "acks": "all",
    "enable.idempotence": True,
    "message.timeout.ms": 10000,
})
lock = threading.Lock()


def register_schemas():
    for name, (subject, schema) in schemas.items():
        registry.set_compatibility(subject_name=subject, level="BACKWARD")
        if subject in registry.get_subjects():
            logger.info("%s backward compatible with %s: %s", name, subject, registry.test_compatibility(subject, schema))
        schema_id = registry.register_schema(subject, schema)
        version = registry.lookup_schema(subject, schema).version
        logger.info("schema %s registered: subject=%s id=%s version=%s", name, subject, schema_id, version)


def schema_name(event):
    if event["event_type"] == "PRODUCT_RECEIVED" and "supplier_id" in event:
        return "product_received_v2"
    return SCHEMAS[event["event_type"]]


def send(event):
    name = schema_name(event)
    value = serializers[name](event, SerializationContext(TOPIC, MessageField.VALUE))
    if event["event_type"] in ("ORDER_CREATED", "ORDER_COMPLETED"):
        key = event["order_id"]
    else:
        key = event["product_id"]
    errors = []
    with lock:
        producer.produce(TOPIC, key=key, value=value, on_delivery=lambda err, msg: errors.append(err))
        producer.flush(15)
    if errors != [None]:
        raise RuntimeError(f"failed to publish event {event['event_id']}: {errors}")
    logger.info("published event_id=%s event_type=%s schema=%s", event["event_id"], event["event_type"], name)
