import json
import os

import psycopg
import pytest

from pipeline import generate, ingest, init, validate


def test_invalid():
    for line in ("null", "[]", "{}", "{", json.dumps({"amount_idr": -2})):
        with pytest.raises(ValueError):
            validate(line)


def test_data():
    assert len(generate(10000)) == 28644


@pytest.fixture
def db():
    if not os.getenv("PGDATABASE"):
        pytest.skip("Set PGDATABASE for SQL tests")
    import uuid

    from psycopg import sql

    with psycopg.connect(autocommit=True) as c:
        schema = sql.Identifier("t_" + uuid.uuid4().hex)
        c.execute(sql.SQL("create schema {}").format(schema))
        try:
            c.execute(sql.SQL("set search_path to {}").format(schema))
            init(c)
            yield c
        finally:
            c.execute(sql.SQL("drop schema {} cascade").format(schema))


def test_recovery(db):
    batch = [json.dumps(r) for r in generate(2)]
    with pytest.raises(RuntimeError):
        ingest(db, batch, fail=True)
    assert db.execute("select count(*) from events").fetchone() == (0,)
    assert ingest(db, batch) == 6
    assert ingest(db, batch) == 0
    assert db.execute("select count(*) from quarantine").fetchone() == (1,)


def test_late_and_conflicting(db):
    rows = {r["kind"]: r for r in generate(1) if "event_id" in r}
    ingest(db, [json.dumps(rows["delivered"])])
    assert db.execute("select ordered_at from live_orders").fetchone() == (None,)
    ingest(db, [json.dumps(rows[k]) for k in ("ordered", "paid")])
    assert ingest(db, [json.dumps(dict(rows["paid"], amount_idr=5))]) == 0
    assert db.execute("select paid_idr=order_idr from live_orders").fetchone() == (
        True,
    )
    assert db.execute("select reason from quarantine").fetchone() == (
        "conflicting replay",
    )
