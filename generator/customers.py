"""The true story: accounts, deals, contracts and every change made to them.

Nothing here is messy. Later steps turn this truth into events, invoices and payments.
"""

from dataclasses import dataclass, field
from datetime import date, timedelta

from .settings import FAULTS, FIRST_DAY, LAST_DAY, SELF_CORRECTING

# (plan, name, [(valid from, price per seat)], last day on sale)
OLD = date(2024, 1, 1)
PLANS = [
    ("STARTER", "Starter", [(OLD, 500)], None),
    ("TEAM", "Team", [(OLD, 900), (date(2026, 4, 6), 1000)], None),
    ("BUSINESS", "Business", [(OLD, 1500), (date(2026, 9, 7), 1700)], None),
    ("ENTERPRISE", "Enterprise", [(OLD, 2400)], None),
    ("LEGACY", "Legacy", [(OLD, 700)], date(2026, 8, 2)),
    ("ANALYTICS", "Analytics", [(date(2026, 6, 1), 1800)], None),
]

INDUSTRIES = ["Retail", "Healthcare", "Manufacturing", "Logistics", "Education", "Media"]
CITIES = ["Bengaluru", "Mumbai", "Pune", "Hyderabad", "Chennai", "Delhi", "Kolkata", "Kochi"]
NAME_A = ["Banyan", "Monsoon", "Saffron", "Lotus", "Indigo Leaf", "Red Earth", "Silver Oak", "Blue Hill"]
NAME_B = ["Textiles", "Foods", "Clinics", "Freight", "Academy", "Studios", "Components", "Stores"]


def plan_price(plan, day):
    """Price per seat on a day, or None if the plan is not on sale."""
    for code, _, prices, last_day in PLANS:
        if code == plan:
            if last_day and day > last_day:
                return None
            valid = [price for start, price in prices if start <= day]
            return valid[-1] if valid else None


def salesforce_id(prefix, number):
    """18-character record ID: 15 characters plus a 3-character checksum, as Salesforce builds them."""
    digits = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"
    tail = ""
    while number:
        number, rest = divmod(number, 62)
        tail = digits[rest] + tail
    base = prefix + "Ws000" + tail.rjust(7, "0")
    checksum = ""
    for start in (0, 5, 10):
        bits = sum(1 << i for i, ch in enumerate(base[start:start + 5]) if ch.isupper())
        checksum += "ABCDEFGHIJKLMNOPQRSTUVWXYZ012345"[bits]
    return base + checksum


@dataclass
class Account:
    id: str
    name: str
    industry: str
    city: str
    created: date


@dataclass
class Deal:
    id: str
    account_id: str
    name: str
    amount: int
    created: date
    closed: date | None  # None means still open
    won: bool


@dataclass
class Contract:
    id: str
    number: str
    account_id: str
    deal_id: str
    plan: str
    created: date
    start: date
    seats: int
    price: int  # per month, before discount
    discount: int | None  # percent, None means no discount
    changes: list = field(default_factory=list)  # (day, kind, new values), oldest first
    end: date | None = None  # first day that is no longer covered

    def terms_on(self, day):
        """Price and discount in force at the start of a day."""
        price, discount = self.price, self.discount
        for changed_on, _, values in self.changes:
            if changed_on < day:
                price = values.get("price", price)
                discount = values.get("discount", discount)
        return price, discount or 0

    def all_billing_dates(self):
        """The same day every month in 2026, whether or not the contract is still active."""
        dates = [date(2026, month, self.start.day) for month in range(1, 13)]
        return [d for d in dates if d >= self.start]

    def billing_dates(self):
        return [d for d in self.all_billing_dates() if not self.end or d < self.end]


@dataclass
class Customers:
    accounts: list
    deals: list
    contracts: list
    deals_without_contract: list  # planted fault R1
    late_contracts: list  # contract appears, but more than 10 days after the deal closed


def day_between(rng, first, last):
    return first + timedelta(days=rng.randint(0, (last - first).days))


def build_customers(rng, settings):
    accounts, deals, contracts = [], [], []

    def new_account(created):
        name = f"{rng.choice(NAME_A)} {rng.choice(NAME_B)} {len(accounts) + 1}"
        account = Account(salesforce_id("001", len(accounts) + 1), name,
                          rng.choice(INDUSTRIES), rng.choice(CITIES), created)
        accounts.append(account)
        return account

    def new_deal(account, created, closed, won, amount):
        deal = Deal(salesforce_id("006", len(deals) + 1), account.id,
                    f"{account.name} deal {len(deals) + 1}", amount, created, closed, won)
        deals.append(deal)
        return deal

    # 60% of contracts already exist on day 1. The rest are signed during the year.
    # The first few signed in 2026 are set up late on purpose.
    late_contracts, late_wanted = [], settings.scaled(SELF_CORRECTING["R1"])
    closed_dates = sorted(
        day_between(rng, date(2025, 1, 5), date(2025, 12, 10)) if i < settings.contracts * 0.6
        else day_between(rng, date(2026, 1, 8), date(2026, 12, 12))
        for i in range(settings.contracts)
    )
    for closed in closed_dates:
        deal_created = closed - timedelta(days=rng.randint(5, 40))
        account = rng.choice(accounts) if accounts and rng.random() < 0.375 else None
        if account is None or account.created >= deal_created:
            account = new_account(deal_created - timedelta(days=1))
        late = closed > FIRST_DAY and len(late_contracts) < late_wanted
        created = closed + timedelta(days=rng.randint(12, 15) if late else rng.randint(1, 6))
        start = created + timedelta(days=rng.randint(1, 5))
        while start.day > 28:  # every month has a 28th, so billing dates stay simple
            start += timedelta(days=1)
        on_sale = [code for code, *_ in PLANS if plan_price(code, created)]
        plan = rng.choice(on_sale)
        seats = rng.randint(5, 60)
        price = plan_price(plan, created) * seats
        deal = new_deal(account, deal_created, closed, True, price * 12)
        contract = Contract(
            salesforce_id("800", len(contracts) + 1), f"{len(contracts) + 1:08d}",
            account.id, deal.id, plan, created, start, seats, price,
            rng.choice([None, None, None, 5, 10, 15, 20]),
        )
        contracts.append(contract)
        if late:
            late_contracts.append(contract)

    for contract in contracts:
        add_changes(rng, contract)

    # Deals that were lost or are still open. They must never be reported as leakage.
    for _ in range(settings.contracts * 15 // 100):
        account = rng.choice(accounts)
        created = max(account.created + timedelta(days=1), day_between(rng, FIRST_DAY, date(2026, 12, 1)))
        lost = rng.random() < 0.8
        closed = created + timedelta(days=rng.randint(3, 40)) if lost else None
        if created <= LAST_DAY:
            new_deal(account, created, closed, False, rng.randint(5, 60) * 1000 * 12)

    # R1: won deals that nobody ever set up as a contract.
    orphans = []
    for _ in range(settings.scaled(FAULTS["R1"])):
        account = rng.choice([a for a in accounts if a.created < FIRST_DAY])
        closed = day_between(rng, date(2026, 1, 20), date(2026, 12, 10))
        created = max(account.created + timedelta(days=1), closed - timedelta(days=rng.randint(5, 40)))
        orphans.append(new_deal(account, created, closed, True, rng.randint(5, 60) * 1000 * 12))

    return Customers(accounts, deals, contracts, orphans, late_contracts)


def add_changes(rng, contract):
    """Edit some contracts during the year.

    A change always falls at least 4 days before the next billing date. That way the CRM event has
    arrived before the invoice, and there is only one right answer for each month.
    """
    dates = contract.all_billing_dates()
    kinds = []
    if rng.random() < 0.22:
        kinds.append("upgrade")
    if rng.random() < 0.14:
        kinds.append("discount")
    ending = rng.random()
    if ending < 0.10:
        kinds.append("terminate")
    elif ending < 0.11:
        kinds.append("delete")
    elif ending < 0.117:
        kinds.append("delete and restore")
    gap_count = max(0, len(dates) - 1)
    gaps = sorted(rng.sample(range(gap_count), min(len(kinds), gap_count)))

    seats, discount = contract.seats, contract.discount
    for kind, gap in zip(kinds, gaps):
        day = day_between(rng, dates[gap] + timedelta(days=3), dates[gap + 1] - timedelta(days=9))
        if kind == "upgrade":
            unit = plan_price(contract.plan, day)
            if unit is None:
                continue  # a retired plan cannot be upgraded
            old_price = contract.terms_on(day)[0]
            seats += rng.randint(3, 25)
            contract.changes.append((day, kind, {"seats": seats, "price": unit * seats, "old_price": old_price}))
        elif kind == "discount":
            # Half of the discounted contracts lose the discount: the field is cleared.
            new = None if discount and rng.random() < 0.5 else rng.choice([d for d in (5, 10, 15, 20) if d != discount])
            contract.changes.append((day, kind, {"discount": new}))
            discount = new
        elif kind == "terminate":
            contract.end = day + timedelta(days=rng.randint(1, 4))
            contract.changes.append((day, kind, {"end": contract.end}))
        elif kind == "delete":
            contract.end = day + timedelta(days=1)
            contract.changes.append((day, kind, {}))
        else:
            contract.changes.append((day, kind, {"restored": day + timedelta(days=rng.randint(1, 3))}))
