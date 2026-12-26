"""Build a self-contained, read-only report from the dbt mart."""

import html
import statistics
import time
import json
from pathlib import Path
import psycopg

queries = [
    """SELECT city,count(*),sum(paid_idr) FROM live_orders WHERE ordered_at IS NOT NULL GROUP BY city ORDER BY city""",
    """SELECT city,sum(orders),sum(paid_idr) FROM analytics.city_daily GROUP BY city ORDER BY city""",
]
with psycopg.connect() as c:
    c.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
    results = [c.execute(q).fetchall() for q in queries]
    assert results[0] == results[1], "Rebuild marts before comparing"
    times = [[], []]
    for i in range(40):
        for j in (i % 2, 1 - i % 2):
            start = time.perf_counter()
            c.execute(queries[j]).fetchall()
            times[j].append((time.perf_counter() - start) * 1000)
    ms = [round(statistics.median(t), 3) for t in times]
    rows = c.execute("""SELECT city,sum(orders),sum(paid),sum(delivered),sum(paid_idr)
        FROM analytics.city_daily GROUP BY city ORDER BY 5 DESC""").fetchall()
    exceptions = c.execute("SELECT count(*) FROM quarantine").fetchone()[0]
totals = [sum(r[j] for r in rows) for j in range(1, 5)]
print(
    json.dumps(
        dict(live_ms=ms[0], mart_ms=ms[1], repetitions=40, orders=int(totals[0]))
    )
)
page = """<!doctype html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>ParcelFlow | Fulfilment</title>
<style>
body{background:#f4f2ec;color:#12352f;font:16px/1.5 system-ui;margin:6% auto;max-width:980px;padding:0 5%}
header{border-bottom:1px solid;display:flex;justify-content:space-between;padding-bottom:14px}
h1{font:clamp(38px,6vw,70px)/1.1 Georgia;margin-bottom:20px}
section{display:flex;flex-wrap:wrap;gap:1em;margin:30px 0}
article{background:#113c35;color:white;flex:1;padding:22px;border-radius:12px;min-width:160px}
b{display:block;color:#cbf989;font-size:30px}table{width:100%;border-collapse:collapse;font-variant-numeric:tabular-nums}
td,th{text-align:right;padding:12px;border-bottom:1px solid #d4d7cd}td:first-child,th:first-child{text-align:left}
i{display:block;height:6px;background:#209979;border-radius:9px;margin-top:4px}small{color:#45675e}div{overflow:auto}
</style><header><strong>PARCELFLOW &nbsp; / &nbsp; 01</strong><span>Indonesia · Synthetic data</span></header>
<h1>From checkout to delivery</h1>
<p>Orders grouped by destination. Revenue includes confirmed payments. Delivery rates use paid orders as the denominator.</p><section>"""
for label, n in zip(
    ["Orders", "Paid", "Delivered", "Quarantined"], [*totals[:3], exceptions]
):
    page += f"<article>{label}<b>{n:,}</b></article>"
page += "</section><div><table><tr><th>City</th><th>Orders</th><th>Paid</th><th>Delivered / paid</th><th>Revenue (IDR)</th></tr>"
for city, n, p, d, amt in rows:
    rate = 100 * d / p if p else 0
    page += f"<tr><td>{html.escape(city)}</td><td>{n:,}</td><td>{p:,}</td><td>{rate:.1f}%<i style='width:{rate:.1f}%'></i></td><td>{amt:,}</td></tr>"
page += f"""</table></div><h2>What changed with precomputation?</h2>
<p>Median city revenue query time fell from <strong>{ms[0]} ms</strong> on the live view to <strong>{ms[1]} ms</strong> on the daily mart.</p>
<small>40 alternating warm reads per query on one local PostgreSQL connection. Both queries returned the same totals. Mart refresh time is excluded. Rebuild after ingestion.</small></html>"""
Path("report.html").write_text(page, encoding="utf8")
