"""At-least-once delivery. Commit the broker offset only after PostgreSQL commits."""

import argparse
import json
import os
import time

import psycopg
from confluent_kafka import Consumer, Producer

from pipeline import ingest, init

TOPIC = "parcel-events"
BROKER = os.getenv("KAFKA_BOOTSTRAP", "127.0.0.1:29092")


def publish(producer, path):
    failures = []

    def ack(err, msg):
        if err:
            failures.append(str(err))

    with open(path, encoding="utf8") as f:
        for line in f:
            try:
                key = str(json.loads(line).get("order_id", "bad"))
            except (ValueError, AttributeError):
                key = "bad"
            producer.produce(TOPIC, key=key, value=line.strip(), on_delivery=ack)
            producer.poll(0)
    if producer.flush(30) or failures:
        raise RuntimeError("Unconfirmed delivery")


def consume(server, group, limit=0):
    consumer = Consumer(
        {
            "bootstrap.servers": server,
            "group.id": group,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
        }
    )
    consumer.subscribe([TOPIC])
    seen = added = 0
    deadline = time.monotonic() + 45
    try:
        with psycopg.connect(autocommit=True) as c:
            init(c)
            while not limit or seen < limit:
                records = consumer.consume(
                    min(500, limit - seen) if limit else 500, timeout=1
                )
                if not records:
                    if limit and time.monotonic() > deadline:
                        raise TimeoutError("No messages")
                    continue
                offsets = {}
                for msg in records:
                    if msg.error():
                        raise RuntimeError(str(msg.error()))
                    offsets[msg.partition()] = msg
                added += ingest(
                    c, [(m.value() or b"").decode(errors="replace") for m in records]
                )
                for msg in offsets.values():
                    consumer.commit(message=msg, asynchronous=False)
                seen += len(records)
                deadline = time.monotonic() + 45
                print(f"received={seen} inserted={added}", flush=True)
    finally:
        consumer.close()
    return seen, added


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("action", choices=["publish", "consume"])
    p.add_argument("--file", default="events.jsonl")
    p.add_argument("--group", default="parcel-v1")
    p.add_argument("--limit", type=int, default=0)
    args = p.parse_args()
    if args.action == "publish":
        publish(
            Producer({"bootstrap.servers": BROKER, "enable.idempotence": True}),
            args.file,
        )
    else:
        consume(BROKER, args.group, args.limit)
