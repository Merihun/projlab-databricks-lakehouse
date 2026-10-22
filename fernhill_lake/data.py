"""Deterministic sample data: a CRM change-data-capture feed and 60 daily order files.

The change feed has what makes CDC hard: updates that change nothing that matters, deletes, customers who
come back after a delete, events with equal timestamps (the ``lsn`` breaks the tie), about 4% of events
delivered late (so files are not in event order), about 1% exact duplicate events, and about 2% invalid
emails. New customers often get their first update within hours, so one batch can hold several events for a
key that is not in the target yet.

The order files gain a ``gift_wrap`` column on day 41, and about 1% of orders are sent again in the next
day's file with a newer status.
"""

from __future__ import annotations

import csv
import json
import random
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

SEED = 1401
START = datetime(2026, 6, 1)
CDC_DAYS, ORDER_DAYS, GIFT_WRAP_DAY = 30, 60, 41
CUSTOMERS, ORDERS_PER_DAY = 6_000, 1_500
CDC_COLUMNS = ("op", "lsn", "event_ts", "customer_id", "email", "first_name", "last_name", "country_code", "loyalty_tier")
FIRST = ("anna", "ben", "chloe", "dev", "ella", "farid", "grace", "hugo", "isla", "jon")
LAST = ("ahmed", "brown", "clark", "diaz", "evans", "fischer", "green", "hughes", "ito", "jones")
COUNTRIES = ("GB", "GB", "GB", "IE", "FR", "DE", "NL", "es", "us")
TIERS = ("bronze", "bronze", "bronze", "silver", "silver", "gold")
STATUSES = ("placed", "shipped", "shipped", "shipped", "cancelled", "refunded")
TS = "%Y-%m-%d %H:%M:%S"


def _email(rng: random.Random, n: int, first: str) -> str | None:
    roll = rng.random()
    if roll < 0.01:
        return None
    if roll < 0.03:
        return rng.choice((f"{first}{n}.example.com", f"{first}{n}@", "unknown"))
    good = f"{first}{n}@example.com"
    return rng.choice((good, good, good, f" {good.upper()} ", good.title()))


def cdc_events(customers: int = CUSTOMERS, days: int = CDC_DAYS) -> list[dict[str, Any]]:
    """Every change event, in the order it was delivered (not event order), duplicates included. Each event
    also carries ``_arrived``: the hour it reached the landing folder, used to name its file."""
    rng = random.Random(SEED)
    events: list[dict[str, Any]] = []
    span = days * 86_400
    for n in range(1, customers + 1):
        first, last = rng.choice(FIRST), rng.choice(LAST)
        state = {"email": _email(rng, n, first), "first_name": first, "last_name": rng.choice((last, last.upper())),
                 "country_code": rng.choice(COUNTRIES), "loyalty_tier": rng.choice(TIERS)}  # fmt: skip
        at = START + timedelta(seconds=rng.randrange(span - 86_400))
        events.append({"op": "I", "event_ts": at, "customer_id": n, **state})
        alive = True
        for _ in range(rng.choice((0, 0, 1, 1, 2, 3, 4))):
            gap = rng.choice((0, 0, rng.randrange(60, 6 * 3_600), rng.randrange(86_400, 10 * 86_400)))
            at = min(at + timedelta(seconds=gap), START + timedelta(seconds=span - 1))
            roll = rng.random()
            if not alive:
                state = {**state, "loyalty_tier": rng.choice(TIERS)}
                events.append({"op": "I", "event_ts": at, "customer_id": n, **state})
                alive = True
            elif roll < 0.08:
                events.append({"op": "D", "event_ts": at, "customer_id": n, "email": None, "first_name": None,
                               "last_name": None, "country_code": None, "loyalty_tier": None})  # fmt: skip
                alive = False
            elif roll < 0.38:  # an update that changes nothing tracked: a name's spelling, or nothing at all
                state = {**state, "first_name": rng.choice((first, first.title()))}
                events.append({"op": "U", "event_ts": at, "customer_id": n, **state})
            else:
                change = rng.choice(("loyalty_tier", "loyalty_tier", "email", "country_code"))
                value = {"loyalty_tier": rng.choice(TIERS), "email": _email(rng, n + 100_000, first),
                         "country_code": rng.choice(COUNTRIES)}[change]  # fmt: skip
                state = {**state, change: value}
                events.append({"op": "U", "event_ts": at, "customer_id": n, **state})
    # The CRM numbers its log in commit order; events committed in the same second keep their order here.
    events.sort(key=lambda e: e["event_ts"])
    for lsn, event in enumerate(events, 1):
        event["lsn"] = lsn * 10
        late = rng.random() < 0.04
        event["_arrived"] = event["event_ts"] + timedelta(hours=rng.randint(2, 30) if late else 0)
    delivered = sorted(events, key=lambda e: (e["_arrived"].strftime("%Y%m%d%H"), rng.random()))
    out = []
    for event in delivered:
        out.append(event)
        if rng.random() < 0.01:
            out.append(dict(event))  # the same event, delivered twice
    return out


def cdc_row(event: dict[str, Any]) -> tuple:
    """An event as a tuple in the order of ``CDC_COLUMNS`` (for ``spark.createDataFrame``)."""
    return tuple(event[c] for c in CDC_COLUMNS)


def cdc_batch(day: int, events: list[dict[str, Any]] | None = None) -> list[dict[str, Any]]:
    """The events that arrived on day 1..30."""
    events = cdc_events() if events is None else events
    date = (START + timedelta(days=day - 1)).date()
    return [e for e in events if e["_arrived"].date() == date]


def order_files(days: int = ORDER_DAYS, per_day: int = ORDERS_PER_DAY, customers: int = CUSTOMERS) -> dict[str, tuple[list[str], list[list[str]]]]:
    """``{file name: (header, rows)}`` for the daily order drops, oldest first."""
    rng = random.Random(SEED + 1)
    files: dict[str, tuple[list[str], list[list[str]]]] = {}
    resend: list[list[str]] = []
    order_id = 0
    for day in range(1, days + 1):
        date = START + timedelta(days=day - 1)
        header = ["order_id", "customer_id", "order_ts", "status", "net_amount", "currency"]
        wrapped = day >= GIFT_WRAP_DAY
        if wrapped:
            header.append("gift_wrap")
        rows = []
        for row in resend:  # yesterday's orders that changed status, sent again
            rows.append(row + (["false"] if wrapped and len(row) == 6 else []))
        resend = []
        for _ in range(per_day):
            order_id += 1
            ts = date + timedelta(seconds=rng.randrange(86_400))
            row = [str(order_id), str(rng.randint(1, customers)), ts.strftime(TS), rng.choice(STATUSES),
                   f"{rng.randint(500, 40_000) / 100:.2f}", "GBP"]  # fmt: skip
            if wrapped:
                row.append(rng.choice(("true", "false", "false")))
            rows.append(row)
            if rng.random() < 0.01:
                again = list(row)
                again[3] = "refunded" if row[3] != "refunded" else "shipped"
                resend.append(again[:6] if not wrapped else again)
        files[f"orders_{date.strftime('%Y%m%d')}.csv"] = (header, rows)
    return files


def write_landing(out_dir: str | Path = "data/landing") -> dict[str, int]:
    """Write ``crm/changes_YYYYMMDD_HH.jsonl`` and ``orders/orders_YYYYMMDD.csv`` under ``out_dir``."""
    root = Path(out_dir)
    (root / "crm").mkdir(parents=True, exist_ok=True)
    (root / "orders").mkdir(parents=True, exist_ok=True)
    by_hour: dict[str, list[str]] = {}
    events = cdc_events()
    for event in events:
        line = {c: (event[c].strftime(TS) if c == "event_ts" else event[c]) for c in CDC_COLUMNS}
        by_hour.setdefault(event["_arrived"].strftime("%Y%m%d_%H"), []).append(json.dumps(line))
    for hour, lines in by_hour.items():
        (root / "crm" / f"changes_{hour}.jsonl").write_text("\n".join(lines) + "\n", encoding="utf-8")
    orders = 0
    for name, (header, rows) in order_files().items():
        with (root / "orders" / name).open("w", newline="", encoding="utf-8") as handle:
            writer = csv.writer(handle, lineterminator="\n")
            writer.writerow(header)
            writer.writerows(rows)
        orders += len(rows)
    return {"cdc_events": len(events), "cdc_files": len(by_hour), "order_rows": orders, "order_files": ORDER_DAYS}
