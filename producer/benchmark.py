
import json
import os
import time
import uuid
import logging

from kafka import KafkaProducer

BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"
)

acks_value = os.getenv("KAFKA_ACKS", "all")
ACKS = int(acks_value) if acks_value.isdigit() else acks_value

TOPIC = "match-events"
TOTAL_MESSAGES = 10000

logging.basicConfig(level=logging.INFO)

def main():
    print("\n===================================")
    print("KAFKA PRODUCER PERFORMANCE TEST")
    print("===================================")
    print(f"ACKS configuration: {ACKS}")
    print(f"Total messages: {TOTAL_MESSAGES}")

    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        acks=ACKS,
        retries=5,
        key_serializer=lambda key: key.encode("utf-8"),
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
        linger_ms=5,
        batch_size=16384
    )

    start_time = time.perf_counter()

    for i in range(TOTAL_MESSAGES):
        event = {
            "eventId": str(uuid.uuid4()),
            "matchId": f"match-{(i % 5) + 1}",
            "sport": "Football",
            "timestamp": time.time(),
            "eventType": "GOAL",
            "data": {
                "team": "Team A",
                "minute": i % 90,
                "player": f"Player {i % 20}"
            }
        }

        producer.send(
            TOPIC,
            key=event["matchId"],
            value=event
        )

    # Wait until all pending messages are delivered.
    producer.flush()

    end_time = time.perf_counter()

    elapsed_time = end_time - start_time

    throughput = TOTAL_MESSAGES / elapsed_time

    print("\n========== RESULTS ==========")
    print(f"ACKS: {ACKS}")
    print(f"Messages sent: {TOTAL_MESSAGES}")
    print(f"Total time: {elapsed_time:.3f} seconds")
    print(f"Throughput: {throughput:.2f} messages/second")
    print("=============================\n")

    producer.close()


if __name__ == "__main__":
    main()
