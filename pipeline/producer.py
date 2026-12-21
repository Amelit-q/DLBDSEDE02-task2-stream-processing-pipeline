import logging
import os
import random
import signal
import time
from datetime import UTC, datetime
from threading import Event
from types import FrameType
from uuid import uuid4

from confluent_kafka import KafkaError, KafkaException, Message, Producer

from pipeline.events import Reading

STATIONS = {"station-01": 9.0, "station-02": 15.0, "station-03": 22.0}
INTERVAL_SECONDS = 5
LOGGER = logging.getLogger(__name__)


def publish(producer: Producer, topic: str, reading: Reading, stop: Event) -> None:
    payload = reading.encode()
    result: list[KafkaError | None] = []

    def delivered(error: KafkaError | None, _message: Message) -> None:
        result.append(error)

    while not stop.is_set():
        result.clear()
        producer.produce(
            topic,
            key=reading.station_id.encode("ascii"),
            value=payload,
            on_delivery=delivered,
        )
        while not result and not stop.is_set():
            producer.poll(0.5)
        if not result:
            return

        error = result[0]
        if error is None:
            LOGGER.info("published %s %s", reading.event_id, reading.station_id)
            return
        if error.code() != KafkaError._MSG_TIMED_OUT and not error.retriable():
            raise KafkaException(error)
        LOGGER.warning(
            "Kafka delivery failed for %s, retrying: %s", reading.event_id, error
        )
        stop.wait(2)


def main() -> None:
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s"
    )
    stop = Event()

    def request_stop(_signum: int, _frame: FrameType | None) -> None:
        stop.set()

    signal.signal(signal.SIGINT, request_stop)
    signal.signal(signal.SIGTERM, request_stop)

    paused_station = os.environ.get("PAUSED_STATION_ID")
    if paused_station and paused_station not in STATIONS:
        raise ValueError(f"unknown station to pause: {paused_station}")
    generator = random.Random(int(os.environ.get("SIMULATION_SEED", "42")))
    producer = Producer(
        {
            "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"],
            "enable.idempotence": True,
            "message.timeout.ms": 10000,
        }
    )
    topic = os.environ["KAFKA_TOPIC"]

    try:
        while not stop.is_set():
            tick_started = time.monotonic()
            measured_at = datetime.now(UTC)
            for station_id, baseline in STATIONS.items():
                if station_id == paused_station or stop.is_set():
                    continue
                concentration = round(max(0, generator.gauss(baseline, 2)), 2)
                reading = Reading(uuid4(), station_id, measured_at, concentration)
                publish(producer, topic, reading, stop)
            stop.wait(max(0, INTERVAL_SECONDS - (time.monotonic() - tick_started)))
    finally:
        producer.flush(2)


if __name__ == "__main__":
    main()
