"""Packs everything into daily files with control totals, and writes the days you ask for."""

import csv
import hashlib
import io
import json
import random
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import date, timedelta
from pathlib import Path

from .billing import TAX_CODE_STARTS, Billing
from .crm_events import CrmFeed
from .customers import PLANS, build_customers, plan_price
from .settings import FIRST_DAY, LAST_DAY, Settings

INVOICE_COLUMNS = ["invoice_id", "contract_id", "period_start", "issued_on", "due_on", "price",
                   "discount_pct", "amount", "status", "updated_at"]
CREDIT_COLUMNS = ["credit_note_id", "invoice_id", "issued_on", "amount", "reason", "updated_at"]
KEY_COLUMNS = ["rule", "record_id", "period_start", "invoice_id", "expected", "actual",
               "amount_at_stake", "opens_on", "closes_on", "cause"]
RESENT_DAY = date(2026, 5, 18)  # this day's payment file is sent again two days later


def to_csv(columns, rows):
    out = io.StringIO()
    writer = csv.DictWriter(out, columns, extrasaction="ignore", lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
    return out.getvalue()


def to_json_lines(rows):
    return "".join(json.dumps(row, default=str) + "\n" for row in rows)


class Dataset:
    """The whole year in memory. The same settings always give the same files."""

    def __init__(self, settings=Settings()):
        self.settings = settings
        rng = random.Random(settings.seed)
        customers = build_customers(rng, settings)
        billing = Billing(rng, settings, customers).run()
        crm = CrmFeed(rng, settings, customers, billing.used).run()

        self.files = defaultdict(dict)  # day -> {path: text}
        self.controls = defaultdict(list)  # day -> [file, row count, total]
        self.rows = Counter()
        self.bad_rows = []
        self.pack_crm(rng, crm)
        self.pack_billing(rng, billing)
        self.pack_price_list()
        self.pack_controls()

        key = sorted(billing.key, key=lambda k: (k["rule"], k["opens_on"], k["record_id"]))
        self.planted = Counter((k["rule"], k["closes_on"] is None) for k in key)
        self.answers = {
            "answer_key.csv": to_csv(KEY_COLUMNS, key),
            "bad_rows.csv": to_csv(["file", "problem", "record_id"], self.bad_rows),
            "credit_note_labels.csv": to_csv(["credit_note_id", "label"], billing.credit_truth),
        }
        self.fingerprint = self.make_fingerprint()

    def add_file(self, day, feed, text, rows, total=None, suffix=""):
        path = f"{feed}/{day}{suffix}.{'csv' if text.startswith(HEADERS) else 'jsonl'}"
        self.files[day][path] = text
        self.controls[day].append({"path": path, "feed": feed, "row_count": len(rows), "amount_total": total})
        self.rows[feed] += len(rows)

    def pack_crm(self, rng, crm):
        by_day = defaultdict(list)
        for delivered, event in crm.lines:
            by_day[delivered].append(event)
            if rng.random() < 0.01:  # the same event delivered twice
                by_day[delivered + timedelta(days=rng.randint(0, 1))].append(event)
        for day in sorted(d for d in by_day if d <= LAST_DAY):
            rng.shuffle(by_day[day])  # arrival order means nothing
            self.add_file(day, "crm_events", to_json_lines(by_day[day]), by_day[day])

        rereads = defaultdict(list)
        for delivered, record in crm.rereads:
            rereads[delivered].append(record)
        for day in sorted(d for d in rereads if d <= LAST_DAY):
            self.add_file(day, "crm_rereads", to_json_lines(rereads[day]), rereads[day])

    def pack_billing(self, rng, billing):
        by_feed_day = defaultdict(list)
        for row in billing.rows:
            by_feed_day[row.feed, row.delivered].append(row)
            if row.feed == "payments" and not row.problem and rng.random() < 0.02:  # sent twice
                by_feed_day[row.feed, row.delivered + timedelta(days=rng.randint(0, 1))].append(row)

        for (feed, day), rows in sorted(by_feed_day.items()):
            if day > LAST_DAY:
                continue
            values = [dict(r.values) for r in rows]
            if feed == "payments":
                order = rng.sample(range(len(rows)), len(rows))
                rows, values = [rows[i] for i in order], [values[i] for i in order]
                text = to_json_lines(values)
            else:
                for v in values:
                    v["updated_at"] = f"{v['updated_at']} 23:00:00"
                columns = CREDIT_COLUMNS
                if feed == "invoices":
                    columns = list(INVOICE_COLUMNS)
                    if day >= TAX_CODE_STARTS:  # a new column appears in the middle of the file
                        columns.insert(columns.index("amount"), "tax_code")
                        for v in values:
                            v["tax_code"] = "GST18"
                text = to_csv(columns, values)
            # Rows whose amount is not a number are left out of the total.
            total = sum(v["amount"] for v in values if isinstance(v["amount"], int))
            self.add_file(day, feed, text, rows, total)
            if feed == "payments" and day == RESENT_DAY:
                self.add_file(day + timedelta(days=2), feed, text, rows, total, suffix="_resent")
            for row in rows:
                if row.problem:
                    self.bad_rows.append({"file": f"{feed}/{day}", "problem": row.problem,
                                          "record_id": row.values.get("payment_id") or row.values["contract_id"]})

    def pack_price_list(self):
        day = FIRST_DAY
        while day <= LAST_DAY:
            if day == FIRST_DAY or day.weekday() == 0:  # a full copy every Monday
                rows = [{"plan_code": code, "plan_name": name, "price_per_seat": plan_price(code, day), "currency": "INR"}
                        for code, name, *_ in PLANS if plan_price(code, day)]
                self.add_file(day, "price_list", to_csv(["plan_code", "plan_name", "price_per_seat", "currency"], rows), rows)
            day += timedelta(days=1)

    def pack_controls(self):
        for day, entries in self.controls.items():
            entries.sort(key=lambda e: e["path"])
            self.files[day][f"control/{day}.json"] = json.dumps({"business_date": str(day), "files": entries})

    def make_fingerprint(self):
        """A short code for the whole data set. Equal codes mean identical files."""
        digest = hashlib.sha256()
        for day in sorted(self.files):
            for path in sorted(self.files[day]):
                digest.update(f"{path}\n{self.files[day][path]}".encode())
        for name in sorted(self.answers):
            digest.update(f"{name}\n{self.answers[name]}".encode())
        return digest.hexdigest()[:12]

    # ---- writing -------------------------------------------------------

    def save_answers(self, folder):
        """Keep the answers away from the landing folder. The pipeline must never read them."""
        for name, text in self.answers.items():
            write(Path(folder) / name, text)

    def land_until(self, folder, last_day):
        """Deliver every day up to last_day that is not there yet. Returns the days written."""
        folder = Path(folder)
        stamp = folder / "_generator.json"
        settings = {"seed": self.settings.seed, "contracts": self.settings.contracts, "fingerprint": self.fingerprint}
        if stamp.exists() and json.loads(stamp.read_text()) != settings:
            raise ValueError(f"{folder} already holds data made with other settings. Empty it first.")
        write(stamp, json.dumps(settings))
        for feed in self.rows:  # some feeds send nothing for weeks, but the pipeline must be able to watch them
            (folder / feed).mkdir(exist_ok=True)

        todo = [day for day in sorted(self.files)
                if day <= last_day and not (folder / f"control/{day}.json").exists()]
        with ThreadPoolExecutor(8) as pool:
            list(pool.map(lambda day: self.write_day(folder, day), todo))
        return todo

    def write_day(self, folder, day):
        """The control file goes last. Its presence means the delivery is complete."""
        for path in sorted(self.files[day], key=lambda p: p.startswith("control/")):
            write(folder / path, self.files[day][path])


HEADERS = ("invoice_id,", "credit_note_id,", "plan_code,")


def write(path, text):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8", newline="\n")


def check_landed(folder, days):
    """Read the landed files back and compare them with their control files."""
    folder = Path(folder)
    entries = [entry for day in days
               for entry in json.loads((folder / f"control/{day}.json").read_text())["files"]]

    def problem(entry):
        text = (folder / entry["path"]).read_text(encoding="utf-8")
        rows = text.count("\n") - (1 if entry["path"].endswith(".csv") else 0)  # a CSV has a header line
        if rows != entry["row_count"]:
            return f"{entry['path']}: expected {entry['row_count']} rows, found {rows}"

    with ThreadPoolExecutor(8) as pool:
        problems = [p for p in pool.map(problem, entries) if p]
    return len(entries), problems
