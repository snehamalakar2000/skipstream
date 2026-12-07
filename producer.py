import json
import random
import time
import os

from confluent_kafka import Producer

from generator import next_event

TOPIC = "listening_events"
EVENTS_PER_SECOND = 4

producer = Producer({
    "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP", "localhost:9094"),  # the "door" we opened for your Mac
    "acks": "all",                          # wait until Kafka has safely stored each event
})

sent = 0
while True:
    event = next_event()                    # 1. get the next fake song play
    producer.produce(
        TOPIC,
        key=event["user_id"],               # 2. key = user_id -> same user, same partition
        value=json.dumps(event),            #    Kafka stores text/bytes, so convert the dict to JSON
    )
    producer.poll(0)                        #    let the Kafka client finish background work
    sent += 1
    if sent % 50 == 0:
        print(f"sent {sent} events")
    time.sleep(random.expovariate(EVENTS_PER_SECOND))  # 3. wait ~0.25s on average, then repeat