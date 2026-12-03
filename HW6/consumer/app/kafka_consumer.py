import base64
import json
import logging
import os
import threading
import time
import traceback
from datetime import datetime, timezone

from confluent_kafka import ConsumerGroupTopicPartitions, Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, OffsetSpec
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import MessageField, SerializationContext

from app import metrics, processor
from app.processor import ValidationError

KAFKA_SERVERS = os.environ.get("KAFKA_SERVERS", "localhost:9092")
SCHEMA_REGISTRY_URL = os.environ.get("SCHEMA_REGISTRY_URL", "http://localhost:8081")
TOPIC = "warehouse-events"
DLQ_TOPIC = "warehouse-events-dlq"
GROUP = "warehouse-state-consumer"
MAX_ATTEMPTS = 3

logger = logging.getLogger("consumer")

deserializer = AvroDeserializer(SchemaRegistryClient({"url": SCHEMA_REGISTRY_URL}))
dlq_producer = Producer({"bootstrap.servers": KAFKA_SERVERS, "acks": "all"})

consumer = None
thread = None
running = threading.Event()


def process(event):
    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            return processor.process(event)
        except ValidationError:
            raise
        except Exception as e:
            if attempt == MAX_ATTEMPTS:
                raise
            logger.warning("processing failed (attempt %s/%s), retry in %ss: %s", attempt, MAX_ATTEMPTS, attempt, e)
            time.sleep(attempt)


def send_to_dlq(msg, event, error_code, error):
    if event is None:
        original = base64.b64encode(msg.value()).decode()
    else:
        original = event
    value = {
        "original_event": original,
        "error_reason": str(error),
        "error_code": error_code,
        "stacktrace": traceback.format_exc(),
        "failed_at": datetime.now(timezone.utc).isoformat(),
        "kafka_metadata": {"topic": msg.topic(), "partition": msg.partition(), "offset": msg.offset()},
    }
    errors = []
    dlq_producer.produce(DLQ_TOPIC, key=msg.key(), value=json.dumps(value, default=str),
                         on_delivery=lambda err, m: errors.append(err))
    dlq_producer.flush(15)
    if errors != [None]:
        raise RuntimeError(f"failed to send to dlq: {errors}")
    logger.warning("sent to dlq: partition=%s offset=%s error_code=%s reason=%s",
                   msg.partition(), msg.offset(), error_code, error)


def handle(msg):
    event = None
    try:
        event = deserializer(msg.value(), SerializationContext(msg.topic(), MessageField.VALUE))
        with metrics.event_processing_duration.time():
            result = process(event)
        metrics.events_processed.labels(event_type=event["event_type"]).inc()
        logger.info("event_id=%s event_type=%s partition=%s offset=%s result=%s",
                    event["event_id"], event["event_type"], msg.partition(), msg.offset(), result)
    except ValidationError as e:
        send_to_dlq(msg, event, "VALIDATION_ERROR", e)
    except Exception as e:
        logger.exception("failed to process message partition=%s offset=%s", msg.partition(), msg.offset())
        send_to_dlq(msg, event, "PROCESSING_ERROR", e)
    consumer.commit(message=msg, asynchronous=False)


def run():
    global consumer
    consumer = Consumer({
        "bootstrap.servers": KAFKA_SERVERS,
        "group.id": GROUP,
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
    })
    consumer.subscribe([TOPIC])
    logger.info("consumer started, group=%s", GROUP)
    try:
        while running.is_set():
            msg = consumer.poll(1)
            if msg is None:
                continue
            if msg.error():
                logger.error("kafka error: %s", msg.error())
                continue
            handle(msg)
    except Exception:
        logger.exception("consumer crashed")
        os._exit(1)
    consumer.close()
    consumer = None
    logger.info("consumer stopped")


def start():
    global thread
    if running.is_set():
        return
    running.set()
    thread = threading.Thread(target=run, daemon=True)
    thread.start()


def stop():
    running.clear()
    thread.join()


def check():
    if consumer is None:
        raise RuntimeError("consumer is stopped")
    consumer.list_topics(TOPIC, timeout=2)


def update_lag(admin):
    partitions = admin.list_topics(TOPIC, timeout=5).topics[TOPIC].partitions
    tps = [TopicPartition(TOPIC, p) for p in partitions]
    group = admin.list_consumer_group_offsets([ConsumerGroupTopicPartitions(GROUP, tps)])[GROUP].result()
    committed = {tp.partition: max(tp.offset, 0) for tp in group.topic_partitions}
    latest = admin.list_offsets({tp: OffsetSpec.latest() for tp in tps})
    for tp, future in latest.items():
        metrics.consumer_lag.labels(partition=tp.partition).set(future.result().offset - committed[tp.partition])


def watch_lag():
    admin = AdminClient({"bootstrap.servers": KAFKA_SERVERS})
    while True:
        try:
            update_lag(admin)
        except Exception:
            logger.exception("failed to update consumer lag")
        time.sleep(5)
