import logging
import os
import threading
import time

from confluent_kafka import KafkaError, KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic
from confluent_kafka.schema_registry import Schema, SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext

KAFKA_SERVERS = os.environ.get("KAFKA_SERVERS", "localhost:9092")
SCHEMA_REGISTRY_URL = os.environ.get("SCHEMA_REGISTRY_URL", "http://localhost:8081")
TOPIC = "movie-events"
MAX_ATTEMPTS = 5

logger = logging.getLogger("kafka")

with open("schemas/movie_event.avsc") as f:
    schema = Schema(f.read(), "AVRO")

registry = SchemaRegistryClient({"url": SCHEMA_REGISTRY_URL})
serializer = AvroSerializer(registry, schema.schema_str)
producer = Producer({
    "bootstrap.servers": KAFKA_SERVERS,
    "acks": "all",
    "enable.idempotence": True,
    "message.timeout.ms": 10000,
})
lock = threading.Lock()


def create_topic():
    admin = AdminClient({"bootstrap.servers": KAFKA_SERVERS})
    topic = NewTopic(TOPIC, num_partitions=3, replication_factor=3, config={"min.insync.replicas": "2"})
    try:
        admin.create_topics([topic])[TOPIC].result()
    except KafkaException as e:
        if e.args[0].code() == KafkaError.TOPIC_ALREADY_EXISTS:
            logger.info("topic %s already exists", TOPIC)
            return False
        raise
    logger.info("topic %s created: 3 partitions, replication factor 3, min.insync.replicas 2", TOPIC)
    return True


def register_schema():
    subject = f"{TOPIC}-value"
    schema_id = registry.register_schema(subject, schema)
    version = registry.lookup_schema(subject, schema).version
    logger.info("schema registered: subject=%s id=%s version=%s", subject, schema_id, version)


def send(event):
    value = serializer(event, SerializationContext(TOPIC, MessageField.VALUE))
    for attempt in range(1, MAX_ATTEMPTS + 1):
        errors = []
        with lock:
            producer.produce(TOPIC, key=event["user_id"], value=value, on_delivery=lambda err, msg: errors.append(err))
            producer.flush(15)
        if errors == [None]:
            logger.info("published event_id=%s event_type=%s timestamp=%s",
                        event["event_id"], event["event_type"], event["timestamp"])
            return
        if attempt == MAX_ATTEMPTS:
            raise RuntimeError(f"failed to publish event {event['event_id']}")
        delay = 0.5 * 2 ** (attempt - 1)
        logger.warning("publish failed (attempt %s/%s), retry in %ss: %s", attempt, MAX_ATTEMPTS, delay, errors)
        time.sleep(delay)
