
import json
import logging
import os
import threading
import time
from contextlib import asynccontextmanager
from datetime import datetime, timezone

from fastapi import FastAPI
from kafka import KafkaConsumer
from kafka.structs import TopicPartition

# -----------------------------------------
# Configuration
# -----------------------------------------

BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"
)

CONSUMER_GROUP = "scoreboard-service"

MATCH_EVENTS_TOPIC = "match-events"
MATCH_ALERTS_TOPIC = "match-alerts"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)

logger = logging.getLogger(__name__)

# -----------------------------------------
# Initial Match State
# -----------------------------------------

MATCH_CONFIG = {
    "match-1": {
        "teams": ["Manchester City", "Arsenal"],
        "sport": "Football"
    },
    "match-2": {
        "teams": ["India", "Australia"],
        "sport": "Cricket"
    },
    "match-3": {
        "teams": ["Real Madrid", "Barcelona"],
        "sport": "Football"
    },
    "match-4": {
        "teams": ["Lakers", "Warriors"],
        "sport": "Basketball"
    },
    "match-5": {
        "teams": ["England", "Pakistan"],
        "sport": "Cricket"
    }
}

match_state = {}

for match_id, config in MATCH_CONFIG.items():
    match_state[match_id] = {
        "teams": config["teams"],
        "sport": config["sport"],
        "score": [0, 0],
        "status": "LIVE",
        "lastEvent": None,
        "lastUpdated": None
    }

# -----------------------------------------
# Shared In-Memory Data
# -----------------------------------------

alerts = []
consumer_lag = {}

state_lock = threading.Lock()
stop_event = threading.Event()

# -----------------------------------------
# Update Match Scores
# -----------------------------------------

def process_match_event(event):

    match_id = event.get("matchId")

    if match_id not in match_state:
        logger.warning("Unknown match ID: %s", match_id)
        return

    event_type = event.get("eventType")
    data = event.get("data", {})

    team = data.get("team")

    with state_lock:

        match = match_state[match_id]

        if team in match["teams"]:

            team_index = match["teams"].index(team)

            if event_type == "GOAL":
                match["score"][team_index] += 1

            elif event_type in ["RUN", "FOUR", "SIX"]:
                match["score"][team_index] += data.get("runs", 0)

            elif event_type in [
                "BASKET",
                "THREE_POINTER",
                "FREE_THROW"
            ]:
                match["score"][team_index] += data.get("points", 0)

        match["lastEvent"] = event
        match["lastUpdated"] = datetime.now(
            timezone.utc
        ).isoformat()

    logger.info(
        "Score updated | Match: %s | Event: %s",
        match_id,
        event_type
    )


# -----------------------------------------
# Process High-Priority Alerts
# -----------------------------------------

def process_alert(event):

    with state_lock:

        alerts.insert(0, event)

        # Keep only the latest 10 alerts.
        del alerts[10:]

    logger.info(
        "New alert | Match: %s | Event: %s",
        event.get("matchId"),
        event.get("eventType")
    )


# -----------------------------------------
# Consumer Lag Monitoring
# -----------------------------------------

def update_consumer_lag(consumer):

    assigned_partitions = consumer.assignment()

    if not assigned_partitions:
        return

    try:
        end_offsets = consumer.end_offsets(
            assigned_partitions
        )

        current_lag = {}

        for partition in assigned_partitions:

            current_position = consumer.position(partition)

            if current_position is None:
                continue

            latest_offset = end_offsets.get(partition, 0)

            lag = max(0, latest_offset - current_position)

            current_lag.setdefault(
                partition.topic, {}
            )[str(partition.partition)] = lag

        with state_lock:
            consumer_lag.clear()
            consumer_lag.update(current_lag)

    except Exception as error:
        logger.error("Unable to calculate consumer lag: %s", error)


# -----------------------------------------
# Kafka Consumer Service
# -----------------------------------------

def start_consumer():

    while not stop_event.is_set():

        consumer = None

        try:

            logger.info("Connecting to Kafka...")

            consumer = KafkaConsumer(
                bootstrap_servers=BOOTSTRAP_SERVERS,
                group_id=CONSUMER_GROUP,
                enable_auto_commit=True,
                auto_offset_reset="earliest",
                value_deserializer=lambda value: json.loads(
                    value.decode("utf-8")
                ),
                consumer_timeout_ms=1000
            )

            consumer.subscribe([
                MATCH_EVENTS_TOPIC,
                MATCH_ALERTS_TOPIC
            ])

            logger.info(
                "Consumer started | Group: %s",
                CONSUMER_GROUP
            )

            while not stop_event.is_set():

                records = consumer.poll(
                    timeout_ms=1000,
                    max_records=100
                )

                for topic_partition, messages in records.items():

                    for message in messages:

                        event = message.value

                        if topic_partition.topic == MATCH_EVENTS_TOPIC:
                            process_match_event(event)

                        elif topic_partition.topic == MATCH_ALERTS_TOPIC:
                            process_alert(event)

                update_consumer_lag(consumer)

        except Exception as error:

            logger.error(
                "Consumer error: %s. Retrying in 5 seconds.",
                error
            )

            stop_event.wait(5)

        finally:

            if consumer is not None:
                consumer.close()

                logger.info("Kafka consumer connection closed.")


# -----------------------------------------
# FastAPI Lifecycle
# -----------------------------------------

consumer_thread = None


@asynccontextmanager
async def lifespan(app: FastAPI):

    global consumer_thread

    stop_event.clear()

    consumer_thread = threading.Thread(
        target=start_consumer,
        daemon=True
    )

    consumer_thread.start()

    logger.info("FastAPI service started.")

    yield

    stop_event.set()

    if consumer_thread is not None:
        consumer_thread.join(timeout=10)

    logger.info("FastAPI service stopped.")


app = FastAPI(
    title="Real-Time Sports Score API",
    description="Kafka-powered live sports scoreboard",
    version="1.0.0",
    lifespan=lifespan
)


# -----------------------------------------
# Endpoint 1: Current Match Scores
# -----------------------------------------

@app.get("/scores")
def get_scores():

    with state_lock:
        return {
            match_id: {
                "teams": match["teams"],
                "score": match["score"],
                "status": match["status"]
            }
            for match_id, match in match_state.items()
        }


# -----------------------------------------
# Endpoint 2: Latest Alerts
# -----------------------------------------

@app.get("/alerts")
def get_alerts():

    with state_lock:
        return list(alerts)


# -----------------------------------------
# Endpoint 3: Consumer Lag
# -----------------------------------------

@app.get("/lag")
def get_lag():

    with state_lock:
        return {
            topic: dict(partitions)
            for topic, partitions in consumer_lag.items()
        }


# -----------------------------------------
# Health Check
# -----------------------------------------

@app.get("/health")
def health():

    return {
        "status": "running",
        "consumer_group": CONSUMER_GROUP,
        "timestamp": datetime.now(
            timezone.utc
        ).isoformat()
    }
