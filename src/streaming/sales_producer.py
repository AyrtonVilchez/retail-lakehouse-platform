
import json
import logging
import time
import uuid
from datetime import datetime, timezone

from confluent_kafka import Producer

from src.streaming.kafka_config import get_kafka_config


logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

TOPIC = "retail-sales"


def delivery_report(error, message):
    """Report the delivery result of a Kafka message."""

    if error is not None:
        logger.error("Delivery failed: %s", error)
    else:
        logger.info(
            "Delivered event to %s [partition %s] at offset %s",
            message.topic(),
            message.partition(),
            message.offset(),
        )


def generate_sales_event():
    """Generate a synthetic retail sales event."""

    return {
        "event_id": str(uuid.uuid4()),
        "event_timestamp": datetime.now(timezone.utc).isoformat(),
        "store_id": f"STORE{uuid.uuid4().int % 20 + 1:03d}",
        "customer_id": f"CUST{uuid.uuid4().int % 10000 + 1:05d}",
        "product_id": f"PROD{uuid.uuid4().int % 1000 + 1:04d}",
        "quantity": 1,
        "unit_price": 49.90,
        "total_amount": 49.90,
        "currency": "PEN",
    }


def produce_sales_events(number_of_events=10, delay_seconds=1):
    """Publish synthetic sales events to Kafka."""

    producer = Producer(get_kafka_config())

    try:
        for _ in range(number_of_events):
            event = generate_sales_event()

            producer.produce(
                topic=TOPIC,
                key=event["event_id"],
                value=json.dumps(event),
                callback=delivery_report,
            )

            producer.poll(0)
            logger.info("Produced event: %s", event["event_id"])

            time.sleep(delay_seconds)

    finally:
        producer.flush()

    logger.info("Finished publishing sales events.")


if __name__ == "__main__":
    produce_sales_events()
