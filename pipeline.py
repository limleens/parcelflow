"""ParcelFlow. The file loader and Kafka consumer share one transactional sink."""

import argparse
import hashlib
import json
import random
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path

import psycopg

ROOT = Path(__file__).parent
KINDS = ("ordered", "paid", "delivered")
CITIES = ("Jakarta", "Bandung", "Surabaya", "Medan", "Denpasar")
FIELDS = ("event_id", "order_id", "kind", "city", "amount_idr", "event_time")


def generate(n):
    rng = random.Random(17)
    rows = []
    for i in range(1, n + 1):
        order = datetime(2026, 1, 1, tzinfo=UTC) + timedelta(minutes=i * 5)
        for kind, delay in zip(KINDS, (0, 10, 60 * (10 + i % 80))):
            if (i % 20 == 0 and kind != "ordered") or (
                i % 7 == 0 and kind == "delivered"
            ):
                continue
            rows.append(
                dict(
                    zip(
                        FIELDS,
                        (
                            f"{i}-{kind}",
                            i,
                            kind,
                            CITIES[i % 5],
                            10000 + (i * 719) % 900000,
                            (order + timedelta(minutes=delay)).isoformat(),
                        ),
                    )
                )
            )
    rows.extend(rows[: n // 10])
    rng.shuffle(rows)
    rows.append({"kind": "paid", "amount_idr": -1})
    return rows


def validate(raw):
    if len(raw) > 1500 or not raw.isascii() or any(ord(ch) < 32 for ch in raw):
        raise ValueError("invalid envelope")
    obj = json.loads(raw)
    if type(obj) != dict or set(obj) != set(FIELDS):
        raise ValueError("invalid schema")
    eid, oid, kind, city, amount, ts = (obj[k] for k in FIELDS)
    if (
        type(oid) != int
        or not 0 < oid < 2**63
        or kind not in KINDS
        or eid != f"{oid}-{kind}"
    ):
        raise ValueError("invalid identity")
    if city not in CITIES or type(amount) != int or not 0 < amount < 2**63:
        raise ValueError("invalid attributes")
    if type(ts) != str:
        raise ValueError("invalid timestamp")
    dt = datetime.fromisoformat(ts)
    if not dt.tzinfo:
        raise ValueError("missing timezone")
    return eid, oid, kind, city, amount, dt.astimezone(UTC)


def init(c):
    with c.transaction():
        c.execute((ROOT / "schema.sql").read_text())


def ingest(c, lines, fail=False):
    good = {}
    bad = set()
    for raw in lines:
        try:
            row = validate(raw)
        except (ValueError, OverflowError, RecursionError):
            bad.add((hashlib.sha256(raw.encode()).hexdigest(), "invalid"))
            continue
        if good.setdefault(row[0], row) != row:
            bad.add((hashlib.sha256(raw.encode()).hexdigest(), "conflicting replay"))
    with c.transaction():
        c.execute("SELECT pg_advisory_xact_lock(42931)")
        c.execute("CREATE TEMP TABLE stage (LIKE events) ON COMMIT DROP")
        with c.cursor().copy(
            "COPY stage(event_id,order_id,kind,city,amount_idr,event_time) FROM STDIN"
        ) as copy:
            for row in good.values():
                copy.write_row(row)
        c.execute("""INSERT INTO quarantine(payload,reason)
            SELECT (to_jsonb(s)-'received_at')::text,'conflicting replay' FROM stage s JOIN events e USING(event_id)
            WHERE (s.city,s.amount_idr,s.event_time) IS DISTINCT FROM (e.city,e.amount_idr,e.event_time)
            ON CONFLICT DO NOTHING""")
        c.cursor().executemany(
            "INSERT INTO quarantine(payload,reason) VALUES (%s,%s) ON CONFLICT DO NOTHING",
            sorted(bad),
        )
        inserted = c.execute("""INSERT INTO events(event_id,order_id,kind,city,amount_idr,event_time)
            SELECT event_id,order_id,kind,city,amount_idr,event_time FROM stage
            ON CONFLICT DO NOTHING""").rowcount
        if fail:
            raise RuntimeError("simulated crash")
    return inserted


def load(path):
    from itertools import islice

    with psycopg.connect(autocommit=True) as c, open(path, encoding="utf8") as f:
        init(c)
        total = added = 0
        start = time.perf_counter()
        while chunk := list(islice(f, 5000)):
            total += len(chunk)
            added += ingest(c, [line.rstrip("\r\n") for line in chunk])
        duration = time.perf_counter() - start
        print(
            json.dumps(
                {
                    "input_rows": total,
                    "inserted": added,
                    "seconds": round(duration, 4),
                    "input_rows_per_second": round(total / duration),
                }
            )
        )
        print(
            "Orders, paid, delivered, paid IDR",
            c.execute(
                "SELECT count(*),count(paid_at),count(delivered_at),sum(paid_idr) FROM live_orders WHERE ordered_at IS NOT NULL"
            ).fetchone(),
        )


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("action", choices=["generate", "load"])
    p.add_argument("--orders", type=int, default=10000)
    p.add_argument("--file", default="events.jsonl")
    a = p.parse_args()
    if a.action == "generate":
        with open(a.file, "w", encoding="utf8") as f:
            for obj in generate(a.orders):
                print(json.dumps(obj), file=f)
    else:
        load(a.file)
