import logging
import os
import signal
from threading import Event
from types import FrameType

import psycopg
from confluent_kafka import Consumer, KafkaException, Message

from pipeline.events import SCHEMA_VERSION, Reading

LOGGER = logging.getLogger(__name__)

INSERT_READING = """
    INSERT INTO readings (event_id, station_id, measured_at, pm25_ug_m3, schema_version)
    VALUES (%s, %s, %s, %s, %s)
    ON CONFLICT (event_id) DO NOTHING
"""

INSERT_REJECTION = """
    INSERT INTO rejected_events (topic, partition_id, kafka_offset, payload, reason)
    VALUES (%s, %s, %s, %s, %s)
    ON CONFLICT (topic, partition_id, kafka_offset) DO NOTHING
"""


def store_and_commit(
    db: psycopg.Connection, consumer: Consumer, message: Message
) -> None:
    payload = message.value()
    try:
        reading = Reading.decode(payload)
        if message.key() != reading.station_id.encode("ascii"):
            raise ValueError("Kafka key does not match station ID")
    except (ValueError, RecursionError) as error:
        with db.transaction():
            db.execute(
                INSERT_REJECTION,
                (
                    message.topic(),
                    message.partition(),
                    message.offset(),
                    payload,
                    str(error),
                ),
            )
        LOGGER.warning(
            "rejected %s[%s] offset %s: %s",
            message.topic(),
            message.partition(),
            message.offset(),
            error,
        )
    else:
        with db.transaction():
            db.execute(
                INSERT_READING,
                (
                    reading.event_id,
                    reading.station_id,
                    reading.measured_at,
                    reading.pm25_ug_m3,
                    SCHEMA_VERSION,
                ),
            )

    partitions = consumer.commit(message=message, asynchronous=False)
    if partitions is None:
        raise RuntimeError("Synchronous offset commit returned no result")
    for partition in partitions:
        if partition.error is not None:
            raise KafkaException(partition.error)


def consume(stop: Event) -> None:
    with psycopg.connect(os.environ["DATABASE_URL"], connect_timeout=5) as db:
        consumer = Consumer(
            {
                "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"],
                "group.id": "pm25-postgres",
                "enable.auto.commit": False,
                "auto.offset.reset": "earliest",
                "allow.auto.create.topics": False,
            }
        )
        try:
            consumer.subscribe([os.environ["KAFKA_TOPIC"]])
            LOGGER.info("consumer subscribed")
            while not stop.is_set():
                message = consumer.poll(1)
                if message is None:
                    continue
                if message.error() is not None:
                    raise KafkaException(message.error())
                store_and_commit(db, consumer, message)
        finally:
            consumer.close()


def main() -> None:
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s"
    )
    stop = Event()

    def request_stop(_signum: int, _frame: FrameType | None) -> None:
        stop.set()

    signal.signal(signal.SIGINT, request_stop)
    signal.signal(signal.SIGTERM, request_stop)

    while not stop.is_set():
        try:
            consume(stop)
        except (psycopg.OperationalError, KafkaException) as error:
            LOGGER.warning(
                "consumer disconnected, retrying from committed offsets: %s", error
            )
            stop.wait(2)


if __name__ == "__main__":
    main()
