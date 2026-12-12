import argparse
import csv
import json
from datetime import date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from random import Random
from tempfile import TemporaryDirectory

from src.config import BILLING_FILE, SESSIONS_FILE, get_settings

SUBSCRIBERS = tuple(range(100001, 101001))
START = datetime(2025, 1, 1)
END = datetime(2025, 4, 1)
TOWERS = (1, 2, 3, 4, 5)
APNS = ("internet", "ims", "corporate")
SESSION_ROWS = 4_000
SESSION_DUPLICATES = 8
INVOICE_ROWS = 3_000
INVOICE_DUPLICATES = 6
ERRORS_PER_KIND = 5

SESSION_ERRORS = (
    {"session_end": None},
    {"session_end": "2024-12-31 23:59:59"},
    {"bytes_uploaded": -1},
    {"bytes_downloaded": None},
    {"bytes_downloaded": 100_000_000_000_000},
    {"subscriber_id": None},
    {"tower_id": None},
)
INVOICE_ERRORS = (
    {"invoice_amount": "-100.00", "paid_amount": "0.00", "payment_status": "unpaid"},
    {"invoice_amount": ""},
    {"invoice_amount": "0.00", "paid_amount": "0.00", "payment_status": "unpaid"},
    {"invoice_amount": "100.00", "paid_amount": "150.00", "payment_status": "paid"},
    {"paid_amount": "0.00", "payment_status": "paid"},
    {"due_date": "2024-12-31"},
    {"billing_period": "2025-02-15"},
)


def add_test_records(rows, errors, duplicate_count, rng):
    indices = rng.sample(range(1, len(rows)), len(errors) * ERRORS_PER_KIND + duplicate_count)
    duplicates = [rows[index].copy() for index in indices[:duplicate_count]]
    for offset, changes in enumerate(errors):
        start = duplicate_count + offset * ERRORS_PER_KIND
        for index in indices[start:start + ERRORS_PER_KIND]:
            rows[index].update(changes)
    rows.extend(duplicates)
    rng.shuffle(rows)


def generate_sessions(rng):
    weights = [12] * 125 + [1] * (len(SUBSCRIBERS) - 125)
    additional_count = SESSION_ROWS - SESSION_DUPLICATES - len(SUBSCRIBERS)
    subscribers = [*SUBSCRIBERS, *rng.choices(SUBSCRIBERS, weights=weights, k=additional_count)]
    period_seconds = int((END - START).total_seconds())
    sessions = []
    for session_id, subscriber_id in enumerate(subscribers, start=1):
        start = START + timedelta(seconds=rng.randrange(period_seconds))
        duration = rng.randint(30, 7_200)
        if session_id == 1:
            start = START.replace(hour=23, minute=55)
            duration = 1_200
        sessions.append({
            "session_id": session_id,
            "subscriber_id": subscriber_id,
            "session_start": start.isoformat(sep=" "),
            "session_end": (start + timedelta(seconds=duration)).isoformat(sep=" "),
            "bytes_uploaded": duration * rng.randint(500, 60_000),
            "bytes_downloaded": duration * rng.randint(10_000, 850_000),
            "apn": rng.choices(APNS, weights=(82, 13, 5))[0],
            "tower_id": rng.choice(TOWERS),
        })
    add_test_records(sessions, SESSION_ERRORS, SESSION_DUPLICATES, rng)
    return sessions


def amount(cents):
    return f"{Decimal(cents).scaleb(-2):.2f}"


def generate_billing(rng):
    months = (date(2025, 1, 1), date(2025, 2, 1), date(2025, 3, 1))
    subscriber_months = [(subscriber, month) for subscriber in SUBSCRIBERS for month in months]
    additional_count = 24
    regular_count = INVOICE_ROWS - INVOICE_DUPLICATES - additional_count
    regular = sorted(rng.sample(subscriber_months, regular_count))
    additional = rng.sample(regular, additional_count)
    invoices = []
    for invoice_id, (subscriber, month) in enumerate(regular + additional, start=1):
        charge = rng.randrange(25_000, 160_001, 100)
        status = rng.choices(("paid", "partially_paid", "unpaid"), weights=(70, 18, 12))[0]
        paid = {"paid": charge, "partially_paid": rng.randrange(100, charge, 100), "unpaid": 0}
        issue_date = month + timedelta(days=rng.randint(0, 4))
        invoices.append({
            "invoice_id": invoice_id,
            "subscriber_id": subscriber,
            "billing_period": month.isoformat(),
            "issue_date": issue_date.isoformat(),
            "due_date": (issue_date + timedelta(days=rng.randint(14, 24))).isoformat(),
            "invoice_amount": amount(charge),
            "paid_amount": amount(paid[status]),
            "payment_status": status,
            "currency": "RUB",
        })
    add_test_records(invoices, INVOICE_ERRORS, INVOICE_DUPLICATES, rng)
    return invoices


def write_sources(data_dir, seed):
    rng = Random(seed)
    sessions = generate_sessions(rng)
    invoices = generate_billing(rng)
    output = Path(data_dir)
    output.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=output) as temp_dir:
        staging = Path(temp_dir)
        sessions_path = staging / SESSIONS_FILE
        billing_path = staging / BILLING_FILE
        with sessions_path.open("w", encoding="utf-8") as target:
            json.dump(sessions, target, ensure_ascii=False, indent=2)
            target.write("\n")
        with billing_path.open("w", encoding="utf-8", newline="") as target:
            writer = csv.DictWriter(target, fieldnames=invoices[0], lineterminator="\n")
            writer.writeheader()
            writer.writerows(invoices)
        sessions_path.replace(output / SESSIONS_FILE)
        billing_path.replace(output / BILLING_FILE)


def main():
    settings = get_settings()
    parser = argparse.ArgumentParser(description="Сгенерировать источники S3 и S4")
    parser.add_argument("--seed", type=int, default=settings.random_seed)
    args = parser.parse_args()
    write_sources(settings.data_dir, args.seed)
    print(f"Generated {SESSION_ROWS} sessions and {INVOICE_ROWS} invoices in {settings.data_dir}")


if __name__ == "__main__":
    main()
