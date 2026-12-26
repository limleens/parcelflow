"""Run against a fresh disposable Postgres DB and librdkafka's embedded mock cluster."""

import json
import tempfile
from pathlib import Path

import psycopg

from pipeline import generate
from stream import Producer, consume, publish

if __name__ == "__main__":
    with psycopg.connect() as c:
        if c.execute("select to_regclass('public.events')").fetchone()[0]:
            raise RuntimeError("Use an empty test database")
    producer = Producer({"test.mock.num.brokers": 1})
    broker = next(iter(producer.list_topics(timeout=5).brokers.values()))
    address = f"{broker.host}:{broker.port}"
    batch = generate(100)
    with tempfile.TemporaryDirectory() as temp:
        file = Path(temp) / "demo.jsonl"
        file.write_text("".join(json.dumps(r) + "\n" for r in batch))
        publish(producer, file)
        assert consume(address, "first", len(batch)) == (len(batch), 276)
        assert consume(address, "replay", len(batch)) == (len(batch), 0)
