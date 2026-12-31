"""Invoices, credit notes and payments, including the planted faults and their answer key.

Every faulty contract gets exactly one kind of fault, so each finding has one clear cause.
"""

from dataclasses import dataclass
from datetime import date, timedelta

from .credit_notes import write_reason
from .settings import FAULTS, FIRST_DAY, LAST_DAY, SELF_CORRECTING

TAX_CODE_STARTS = date(2026, 4, 1)  # the billing system adds a column on this day


@dataclass
class Row:
    """One row in one feed, and the day it is delivered."""
    feed: str
    delivered: date
    values: dict
    problem: str | None = None  # set when the row is broken on purpose


def net(price, discount):
    return price * (100 - discount) // 100


class Billing:
    def __init__(self, rng, settings, customers):
        self.rng, self.settings, self.customers = rng, settings, customers
        self.rows, self.key, self.credit_truth = [], [], []
        self.invoice_count = self.payment_count = self.credit_count = 0
        self.contracts = {c.id: c for c in customers.contracts}
        self.used = {c.id for c in customers.late_contracts}  # already carries a planted case

    # ---- small helpers -------------------------------------------------

    def days(self, low, high):
        return timedelta(days=self.rng.randint(low, high))

    def add_key(self, rule, record_id, period, invoice_id, expected, actual, at_stake, opens, closes, cause):
        if opens <= LAST_DAY:
            self.key.append({
                "rule": rule, "record_id": record_id, "period_start": period, "invoice_id": invoice_id,
                "expected": expected, "actual": actual, "amount_at_stake": at_stake,
                "opens_on": opens, "closes_on": closes if closes and closes <= LAST_DAY else None, "cause": cause,
            })

    def pick(self, rule, table, candidates):
        """Choose contracts that do not carry another planted case."""
        free = [c for c in candidates if c.id not in self.used]
        chosen = self.rng.sample(free, min(len(free), self.settings.scaled(table[rule])))
        self.used.update(c.id for c in chosen)
        return chosen

    def invoice(self, contract, period, price, discount, issued=None):
        """Create an invoice and deliver it the same night."""
        self.invoice_count += 1
        issued = issued or period
        values = {
            "invoice_id": f"INV-{self.invoice_count:07d}", "contract_id": contract.id,
            "period_start": period, "issued_on": issued, "due_on": issued + timedelta(days=15),
            "price": price, "discount_pct": discount, "amount": net(price, discount),
            "status": "ISSUED", "updated_at": issued,
        }
        self.rows.append(Row("invoices", issued, values))
        return values

    def resend(self, invoice, day, **changes):
        """Billing sends the whole row again when anything on it changes."""
        self.rows.append(Row("invoices", day, {**invoice, **changes, "updated_at": day}))

    def pay(self, invoice, amount, paid, delay=0, kind="PAYMENT", status="SUCCESS"):
        self.payment_count += 1
        rng = self.rng
        clock = f"{rng.randint(8, 21):02d}:{rng.randint(0, 59):02d}:{rng.randint(0, 59):02d}"
        self.rows.append(Row("payments", paid + timedelta(days=delay), {
            "payment_id": f"PAY-{self.payment_count:07d}", "invoice_id": invoice["invoice_id"],
            "type": kind, "status": status, "amount": amount,
            "method": rng.choice(["UPI", "NEFT", "CARD"]), "paid_at": f"{paid}T{clock}+05:30",
        }))

    def pay_normally(self, invoice, amount=None, earliest=1):
        """Most customers pay within 28 days. 3% of payment messages arrive up to 10 days late."""
        rng = self.rng
        amount = invoice["amount"] if amount is None else amount
        paid = invoice["issued_on"] + self.days(earliest, 28)
        delay = rng.randint(1, 10) if rng.random() < 0.03 else 0
        if rng.random() < 0.02:
            self.pay(invoice, amount, paid - timedelta(days=1), status="FAILED")
        if rng.random() < 0.03:
            first = amount // 2
            self.pay(invoice, first, paid, delay)
            self.pay(invoice, amount - first, paid + timedelta(days=1), delay)
        else:
            self.pay(invoice, amount, paid, delay)

    # ---- the year ------------------------------------------------------

    def run(self):
        self.plan_faults()
        for contract in self.customers.contracts:
            for period in contract.billing_dates():
                if (contract.id, period) not in self.handled:
                    self.normal_month(contract, period)
        self.break_some_rows()
        return self

    def normal_month(self, contract, period):
        price, discount = contract.terms_on(period)
        invoice = self.invoice(contract, period, price, discount)
        chance = self.rng.random()
        if chance < 0.01:  # a harmless edit: same money, newer row
            self.resend(invoice, period + self.days(1, 5))
        elif chance < 0.02:  # delivered a little late, but inside the 5 days that R2 allows
            self.rows[-1].delivered = period + self.days(1, 3)
        if self.rng.random() < 0.04 and contract.id not in self.used:
            self.credit(contract, invoice)
        else:
            self.pay_normally(invoice)

    def credit(self, contract, invoice):
        """A credit note lowers what the customer owes. If they already paid, they get a refund."""
        self.credit_count += 1
        amount = invoice["amount"] * self.rng.randint(5, 30) // 100
        issued = invoice["issued_on"] + self.days(3, 20)
        text, label = write_reason(self.rng, invoice["period_start"])
        note_id = f"CRN-{self.credit_count:06d}"
        self.rows.append(Row("credit_notes", issued, {
            "credit_note_id": note_id, "invoice_id": invoice["invoice_id"],
            "issued_on": issued, "amount": amount, "reason": text, "updated_at": issued,
        }))
        self.credit_truth.append({"credit_note_id": note_id, "label": label})
        if self.rng.random() < 0.5:
            self.pay(invoice, invoice["amount"], invoice["issued_on"] + self.days(1, 25))
            self.pay(invoice, amount, issued + self.days(1, 3), kind="REFUND")
        else:
            self.pay(invoice, invoice["amount"] - amount, issued + self.days(1, 8))

    # ---- planted faults ------------------------------------------------

    def plan_faults(self):
        self.handled = set()  # contract months that already have their invoice
        contracts = self.customers.contracts
        self.never_set_up()
        for real, table in ((True, FAULTS), (False, SELF_CORRECTING)):
            self.not_collected(real, table)
            self.wrong_terms("R3", "upgrade", real, table)
            self.wrong_terms("R4", "discount", real, table)
            self.billed_after_end(real, table)
            self.never_billed(real, table, contracts)
            self.billed_twice(real, table, contracts)

    def never_set_up(self):
        for deal in self.customers.deals_without_contract:
            self.add_key("R1", deal.id, None, None, 1, 0, deal.amount,
                         deal.closed + timedelta(days=10), None, "Won deal never set up")
        deals = {d.id: d for d in self.customers.deals}
        for contract in self.customers.late_contracts:
            deal = deals[contract.deal_id]
            self.add_key("R1", deal.id, None, None, 1, 0, deal.amount,
                         deal.closed + timedelta(days=10), contract.created, "Contract set up late")

    def months(self, contract, last_day):
        return [d for d in contract.billing_dates() if FIRST_DAY <= d <= last_day]

    def never_billed(self, real, table, contracts):
        eligible = [c for c in contracts if self.months(c, date(2026, 12, 10))]
        for contract in self.pick("R2", table, eligible):
            period = self.rng.choice(self.months(contract, date(2026, 12, 10)))
            self.handled.add((contract.id, period))
            owed = net(*contract.terms_on(period))
            closes = None
            if not real:
                closes = period + self.days(7, 12)
                self.pay_normally(self.invoice(contract, period, *contract.terms_on(period), issued=closes))
            self.add_key("R2", contract.id, period, None, owed, 0, owed, period + timedelta(days=5), closes,
                         "Month never billed" if real else "Billed late")

    def wrong_terms(self, rule, kind, real, table):
        """Billing misses a price or discount change and keeps using the old terms."""
        def missed_months(contract):
            changed = next((day for day, k, _ in contract.changes if k == kind), None)
            if not changed:
                return []
            before, after = contract.terms_on(changed), contract.terms_on(changed + timedelta(days=1))
            return [] if before == after else [d for d in self.months(contract, date(2026, 12, 20)) if d > changed]

        eligible = [c for c in self.customers.contracts if missed_months(c)]
        for contract in self.pick(rule, table, eligible):
            changed = next(day for day, k, _ in contract.changes if k == kind)
            old_price, old_discount = contract.terms_on(changed)
            for period in missed_months(contract)[:self.rng.randint(1, 3) if real else 1]:
                self.handled.add((contract.id, period))
                price, discount = contract.terms_on(period)
                used = (old_price, discount) if rule == "R3" else (price, old_discount)
                invoice = self.invoice(contract, period, *used)
                closes = None
                if real:
                    self.pay_normally(invoice)
                else:
                    closes = period + self.days(2, 6)
                    fixed = {"price": price, "discount_pct": discount, "amount": net(price, discount)}
                    self.resend(invoice, closes, **fixed)
                    self.pay_normally({**invoice, **fixed}, earliest=8)
                expected, actual = (price, old_price) if rule == "R3" else (discount, old_discount)
                self.add_key(rule, contract.id, period, invoice["invoice_id"], expected, actual,
                             net(price, discount) - net(*used), period, closes,
                             "Billing kept the old terms" if real else "Old terms, corrected later")

    def billed_after_end(self, real, table):
        def months_after(contract):
            return [d for d in contract.all_billing_dates()
                    if contract.end and contract.end <= d <= date(2026, 12, 20)]

        eligible = [c for c in self.customers.contracts if months_after(c)]
        for contract in self.pick("R5", table, eligible):
            for period in months_after(contract)[:self.rng.randint(1, 2) if real else 1]:
                invoice = self.invoice(contract, period, *contract.terms_on(period))
                self.settle_or_cancel("R5", contract, invoice, period, real, "Billed after the contract ended")

    def billed_twice(self, real, table, contracts):
        eligible = [c for c in contracts if self.months(c, date(2026, 12, 15))]
        for contract in self.pick("R6", table, eligible):
            period = self.rng.choice(self.months(contract, date(2026, 12, 15)))
            self.handled.add((contract.id, period))
            terms = contract.terms_on(period)
            self.pay_normally(self.invoice(contract, period, *terms))
            second = self.invoice(contract, period, *terms, issued=period + self.days(1, 3))
            self.settle_or_cancel("R6", contract, second, period, real, "Same month billed twice")

    def settle_or_cancel(self, rule, contract, invoice, period, real, cause):
        """A real fault is paid by the customer. A self-correcting one is cancelled a few days later."""
        closes = None
        if real:
            self.pay_normally(invoice)
        else:
            closes = invoice["issued_on"] + self.days(2, 6)
            self.resend(invoice, closes, status="CANCELLED")
        self.add_key(rule, contract.id, period, invoice["invoice_id"], 0, invoice["amount"], -invoice["amount"],
                     invoice["issued_on"], closes, cause if real else cause + ", then cancelled")

    def not_collected(self, real, table):
        last = LAST_DAY - timedelta(days=46)  # leaves room for 15 days to pay and 30 days overdue
        eligible = [c for c in self.customers.contracts if self.months(c, last)]
        for contract in self.pick("R7", table, eligible):
            period = self.rng.choice(self.months(contract, last))
            self.handled.add((contract.id, period))
            invoice = self.invoice(contract, period, *contract.terms_on(period))
            owed, paid, closes = invoice["amount"], 0, None
            overdue = invoice["due_on"] + timedelta(days=30)
            pay_day = invoice["issued_on"] + self.days(2, 25)
            if not real:
                cause = "Paid very late"
                closes = overdue + self.days(2, 15)
                self.pay(invoice, owed, closes)
            else:
                cause = self.rng.choice(["Never paid"] * 5 + ["Part paid"] * 3 + ["Payment failed", "Paid, then reversed"])
                if cause == "Part paid":
                    paid = owed * self.rng.choice([25, 50, 75]) // 100
                    self.pay(invoice, paid, pay_day)
                elif cause == "Payment failed":
                    self.pay(invoice, owed, pay_day, status="FAILED")
                elif cause == "Paid, then reversed":
                    self.pay(invoice, owed, pay_day)
                    self.pay(invoice, owed, pay_day + self.days(1, 5), kind="REFUND")
            self.add_key("R7", contract.id, period, invoice["invoice_id"], owed, paid, owed - paid, overdue, closes, cause)

    # ---- broken rows ---------------------------------------------------

    def break_some_rows(self):
        """Send a broken copy first. The good row follows one day later, as a source team would fix it."""
        def spoil(feed, wanted, problem, change, keep=lambda row: True):
            pool = [r for r in self.rows if r.feed == feed and not r.problem and r.delivered < date(2026, 12, 20) and keep(r)]
            for row in self.rng.sample(pool, min(len(pool), self.settings.scaled(wanted))):
                self.rows.append(Row(feed, row.delivered, {**row.values, **change(row.values)}, problem))
                row.delivered += timedelta(days=1)

        def simple(row):  # not part of a planted case, and only ever sent once
            v = row.values
            return v["contract_id"] not in self.used and v["issued_on"] == v["updated_at"] == row.delivered

        july = lambda row: simple(row) and row.delivered.month == 7
        spoil("invoices", 15, "missing invoice_id", lambda v: {"invoice_id": ""}, simple)
        spoil("invoices", 15, "unreadable date", lambda v: {"period_start": f"{v['period_start']:%d}-13-2026"}, simple)
        spoil("invoices", 10, "negative amount", lambda v: {"amount": -v["amount"]}, simple)
        spoil("invoices", 12, "text in amount", lambda v: {"amount": f"Rs {v['amount']:,}"}, july)
        spoil("payments", 15, "missing invoice_id", lambda v: {"invoice_id": ""},
              lambda row: row.values["status"] == "SUCCESS" and str(row.delivered) == row.values["paid_at"][:10])
