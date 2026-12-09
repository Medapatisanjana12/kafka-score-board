
import json
import os
import time
import uuid
import random
import logging
import threading

from datetime import datetime, timezone
from concurrent.futures import ThreadPoolExecutor
from kafka import KafkaProducer
from kafka.errors import KafkaError

# -----------------------------------------
# Configuration
# -----------------------------------------

BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"
)

ACKS = os.getenv("KAFKA_ACKS", "all")

MATCH_EVENTS_TOPIC = "match-events"
MATCH_ALERTS_TOPIC = "match-alerts"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)

logger = logging.getLogger(__name__)

stop_event = threading.Event()

# -----------------------------------------
# Sports Match Configuration
# -----------------------------------------

MATCHES = [
    {
        "match_id": "match-1",
        "sport": "Football",
        "teams": ["Manchester City", "Arsenal"],
        "events": ["GOAL", "YELLOW_CARD", "CORNER", "SHOT"]
    },
    {
        "match_id": "match-2",
        "sport": "Cricket",
        "teams": ["India", "Australia"],
        "events": ["RUN", "FOUR", "SIX", "WICKET"]
    },
    {
        "match_id": "match-3",
        "sport": "Football",
        "teams": ["Real Madrid", "Barcelona"],
        "events": ["GOAL", "YELLOW_CARD", "CORNER", "SHOT"]
    },
    {
        "match_id": "match-4",
        "sport": "Basketball",
        "teams": ["Lakers", "Warriors"],
        "events": ["BASKET", "THREE_POINTER", "FREE_THROW"]
    },
    {
        "match_id": "match-5",
        "sport": "Cricket",
        "teams": ["England", "Pakistan"],
        "events": ["RUN", "FOUR", "SIX", "WICKET"]
    }
]

# -----------------------------------------
# Kafka Producer Initialization
# -----------------------------------------

def create_producer():
    while not stop_event.is_set():
        try:
            producer = KafkaProducer(
                bootstrap_servers=BOOTSTRAP_SERVERS,
                acks=ACKS,
                retries=5,
                key_serializer=lambda key: key.encode("utf-8"),
                value_serializer=lambda value: json.dumps(value).encode("utf-8"),
                request_timeout_ms=30000,
                max_block_ms=60000
            )

            logger.info(
                "Connected to Kafka at %s with acks=%s",
                BOOTSTRAP_SERVERS,
                ACKS
            )

            return producer

        except Exception as error:
            logger.error("Kafka connection failed: %s", error)
            logger.info("Retrying connection in 5 seconds...")
            stop_event.wait(5)

    return None


producer = create_producer()

if producer is None:
    raise SystemExit("Could not connect to Kafka.")


# -----------------------------------------
# Event Generation
# -----------------------------------------

def generate_event(match):
    event_type = random.choice(match["events"])
    team = random.choice(match["teams"])

    event_data = {
        "team": team,
        "minute": random.randint(1, 90),
        "player": f"Player {random.randint(1, 20)}"
    }

    if event_type == "GOAL":
        event_data["points"] = 1

    elif event_type in ["FOUR", "SIX", "RUN"]:
        event_data["runs"] = {
            "FOUR": 4,
            "SIX": 6
        }.get(event_type, random.randint(1, 3))

    elif event_type == "BASKET":
        event_data["points"] = 2

    elif event_type == "THREE_POINTER":
        event_data["points"] = 3

    elif event_type == "FREE_THROW":
        event_data["points"] = 1

    return {
        "eventId": str(uuid.uuid4()),
        "matchId": match["match_id"],
        "sport": match["sport"],
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "eventType": event_type,
        "data": event_data
    }


# -----------------------------------------
# Delivery Callback
# -----------------------------------------

def on_delivery_success(record_metadata):
    logger.info(
        "Delivered | Topic: %s | Partition: %s | Offset: %s",
        record_metadata.topic,
        record_metadata.partition,
        record_metadata.offset
    )


def on_delivery_error(error):
    logger.error("Message delivery failed: %s", error)


# -----------------------------------------
# Publish Events
# -----------------------------------------

def publish_event(event):
    match_id = event["matchId"]

    try:
        # Publish every event to match-events.
        future = producer.send(
            MATCH_EVENTS_TOPIC,
            key=match_id,
            value=event
        )

        future.add_callback(on_delivery_success)
        future.add_errback(on_delivery_error)

        # Publish important events to match-alerts.
        if event["eventType"] in [
            "GOAL",
            "WICKET",
            "RED_CARD",
            "SIX",
            "THREE_POINTER"
        ]:
            alert_future = producer.send(
                MATCH_ALERTS_TOPIC,
                key=match_id,
                value=event
            )

            alert_future.add_callback(on_delivery_success)
            alert_future.add_errback(on_delivery_error)

        logger.info(
            "Published | Match: %s | Sport: %s | Event: %s",
            match_id,
            event["sport"],
            event["eventType"]
        )

    except KafkaError as error:
        logger.error("Kafka publishing error: %s", error)


# -----------------------------------------
# Concurrent Match Simulation
# -----------------------------------------

def simulate_match(match):
    logger.info(
        "Started simulation: %s | %s vs %s",
        match["match_id"],
        match["teams"][0],
        match["teams"][1]
    )

    while not stop_event.is_set():

        event = generate_event(match)

        publish_event(event)

        # Generate the next event after 1-4 seconds.
        delay = random.randint(1, 4)

        stop_event.wait(delay)


# -----------------------------------------
# Main Application
# -----------------------------------------

def main():
    logger.info("Starting Real-Time Sports Score Producer")
    logger.info("Total concurrent matches: %s", len(MATCHES))

    try:
        with ThreadPoolExecutor(max_workers=5) as executor:

            futures = [
                executor.submit(simulate_match, match)
                for match in MATCHES
            ]

            for future in futures:
                future.result()

    except KeyboardInterrupt:
        logger.info("Producer shutdown requested.")

    finally:
        stop_event.set()

        logger.info("Flushing pending Kafka messages...")
        producer.flush(timeout=30)
        producer.close(timeout=30)

        logger.info("Producer stopped successfully.")


if __name__ == "__main__":
    main()
