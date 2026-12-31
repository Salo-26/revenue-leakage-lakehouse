"""Turns the customer story into change events in the layout Salesforce publishes.

What makes this feed hard, all of it taken from the Salesforce documentation:
- An update lists every field, but only changed fields carry a value. The rest are empty.
- A field that somebody cleared is empty too. Only the header tells the two apart.
- changedFields is filled for updates only. It is empty for creates, deletes and restores.
- A gap event says that a record changed, but not how.
"""

from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone

from .customers import salesforce_id
from .settings import FIRST_DAY, LAST_DAY

IST = timezone(timedelta(hours=5, minutes=30))
USERS = [salesforce_id("005", n) for n in range(1, 6)]

FIELDS = {
    "Account": ["Name", "Industry", "Phone", "BillingCity", "Region__c", "CreatedDate", "LastModifiedDate"],
    "Opportunity": ["Name", "AccountId", "StageName", "Amount", "CloseDate", "CreatedDate", "LastModifiedDate"],
    "Contract": ["ContractNumber", "AccountId", "Opportunity__c", "Status", "StartDate", "End_Date__c",
                 "Plan_Code__c", "Seats__c", "Monthly_Price__c", "Discount_Pct__c", "Description",
                 "CreatedDate", "LastModifiedDate"],
}


@dataclass
class Event:
    entity: str
    ids: list
    kind: str  # CREATE, UPDATE, DELETE, UNDELETE or GAP_UPDATE
    at: datetime
    values: dict  # new values. For an update, only what changed
    transaction: str
    position: int = 1  # order inside the transaction
    delay: int = 0  # days between the change and its delivery

    @property
    def delivered(self):
        return max(self.at.date(), FIRST_DAY) + timedelta(days=self.delay)


def utc_text(moment):
    return moment.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def to_json(event, commit_number):
    update = event.kind == "UPDATE"
    values = dict(event.values)
    if event.kind != "GAP_UPDATE" and event.kind != "DELETE":
        values["LastModifiedDate"] = utc_text(event.at)
    header = {
        "entityName": event.entity,
        "recordIds": event.ids,
        "changeType": event.kind,
        "changeOrigin": "",
        "transactionKey": event.transaction,
        "sequenceNumber": event.position,
        "commitTimestamp": int(event.at.timestamp() * 1000),
        "commitNumber": commit_number,
        "commitUser": USERS[commit_number % len(USERS)],
        "nulledFields": [f for f, v in values.items() if update and v is None],
        "diffFields": [],
        "changedFields": list(values) if update else [],
    }
    return {"ChangeEventHeader": header, **{f: values.get(f) for f in FIELDS[event.entity]}}


class CrmFeed:
    def __init__(self, rng, settings, customers, planted):
        self.rng, self.settings, self.customers = rng, settings, customers
        self.planted = planted  # contracts that carry a fault. They get no gap events
        self.events, self.rereads = [], []

    def at(self, day):
        """A random moment in Indian working hours, so the date is the same in UTC."""
        seconds = self.rng.randint(9 * 3600, 20 * 3600 - 1)
        return datetime(day.year, day.month, day.day, tzinfo=IST) + timedelta(seconds=seconds)

    def add(self, entity, ids, kind, at, values, transaction=None, position=1, delay=None):
        if delay is None:  # 3% of updates arrive a day or two late
            delay = self.rng.randint(1, 2) if kind == "UPDATE" and self.rng.random() < 0.03 else 0
        transaction = transaction or f"{self.rng.getrandbits(128):032x}"
        # Copy the values, or a later edit to the same record would rewrite this older event.
        event = Event(entity, ids, kind, at, dict(values), transaction, position, delay)
        self.events.append(event)
        return event

    def run(self):
        for account in self.customers.accounts:
            self.account(account)
        for deal in self.customers.deals:
            self.deal(deal)
        gap_wanted = self.settings.scaled(20)
        for contract in self.customers.contracts:
            wants_gap = (gap_wanted > 0 and contract.id not in self.planted
                         and any(kind == "upgrade" for _, kind, _ in contract.changes))
            gap_wanted -= wants_gap
            self.contract(contract, wants_gap)
        self.region_updates()
        self.number_commits()
        return self

    def phone(self):
        return f"+91 00000 {self.rng.randint(0, 99999):05d}"  # not a dialable number

    def account(self, a):
        at = self.at(a.created)
        self.add("Account", [a.id], "CREATE", at, {
            "Name": a.name, "Industry": a.industry, "Phone": self.phone(), "BillingCity": a.city,
            "Region__c": None, "CreatedDate": utc_text(at)})
        if self.rng.random() < 0.15 and a.created < date(2026, 12, 1):
            first = max(a.created + timedelta(days=1), FIRST_DAY)
            day = first + timedelta(days=self.rng.randint(0, (LAST_DAY - first).days))
            self.add("Account", [a.id], "UPDATE", self.at(day), {"Phone": self.phone()})

    def deal(self, d):
        # A deal that closed before 2026 arrives once, already closed. It stands in for a first full export.
        already_closed = d.closed and d.closed < FIRST_DAY
        stage = "Closed Won" if d.won else "Closed Lost"
        at = self.at(d.closed if already_closed else d.created)
        self.add("Opportunity", [d.id], "CREATE", at, {
            "Name": d.name, "AccountId": d.account_id, "StageName": stage if already_closed else "Prospecting",
            "Amount": d.amount, "CloseDate": str(d.closed or d.created + timedelta(days=45)),
            "CreatedDate": utc_text(at)})
        if d.closed and not already_closed:
            self.add("Opportunity", [d.id], "UPDATE", self.at(d.closed), {"StageName": stage})

    def contract(self, c, wants_gap):
        at = self.at(c.created)
        record = {
            "ContractNumber": c.number, "AccountId": c.account_id, "Opportunity__c": c.deal_id,
            "Status": "Activated", "StartDate": str(c.start), "End_Date__c": None, "Plan_Code__c": c.plan,
            "Seats__c": c.seats, "Monthly_Price__c": c.price, "Discount_Pct__c": c.discount,
            "Description": None, "CreatedDate": utc_text(at)}
        self.add("Contract", [c.id], "CREATE", at, record)

        for day, kind, new in c.changes:
            at = self.at(day)
            if kind == "upgrade":
                change = {"Seats__c": new["seats"], "Monthly_Price__c": new["price"]}
                record.update(change)
                if wants_gap:
                    gap = self.add("Contract", [c.id], "GAP_UPDATE", at, {}, delay=0)
                    read_on = gap.delivered + timedelta(days=self.rng.randint(1, 2))
                    self.rereads.append((read_on, {"entityName": "Contract", "recordId": c.id, "readOn": str(read_on),
                                                   "record": {**record, "LastModifiedDate": utc_text(at)}}))
                    wants_gap = False
                elif self.rng.random() < 0.2:
                    # Two edits in one transaction. Only the position tells which came last.
                    draft = {"Seats__c": new["seats"], "Monthly_Price__c": new["old_price"] + 100}
                    first = self.add("Contract", [c.id], "UPDATE", at, draft, delay=0)
                    self.add("Contract", [c.id], "UPDATE", at, {"Monthly_Price__c": new["price"]},
                             transaction=first.transaction, position=2, delay=0)
                else:
                    self.add("Contract", [c.id], "UPDATE", at, change)
            elif kind == "discount":
                record["Discount_Pct__c"] = new["discount"]
                self.add("Contract", [c.id], "UPDATE", at, {"Discount_Pct__c": new["discount"]})
            elif kind == "terminate":
                change = {"Status": "Terminated", "End_Date__c": str(new["end"])}
                record.update(change)
                self.add("Contract", [c.id], "UPDATE", at, change)
            else:
                if kind == "delete" and self.rng.random() < 0.25:
                    # An older edit that arrives after the delete. It must not bring the contract back.
                    self.add("Contract", [c.id], "UPDATE", self.at(day - timedelta(days=1)),
                             {"Description": "Duplicate record, to be removed"}, delay=self.rng.randint(2, 3))
                self.add("Contract", [c.id], "DELETE", at, {})
                if kind == "delete and restore":
                    self.add("Contract", [c.id], "UNDELETE", self.at(new["restored"]), record)

    def region_updates(self):
        """One edit applied to many accounts at once arrives as a single event with several record IDs."""
        old = [a for a in self.customers.accounts if a.created < FIRST_DAY]
        for _ in range(self.settings.scaled(30)):
            ids = [a.id for a in self.rng.sample(old, min(len(old), self.rng.randint(5, 20)))]
            day = FIRST_DAY + timedelta(days=self.rng.randint(1, 360))
            self.add("Account", ids, "UPDATE", self.at(day), {"Region__c": self.rng.choice(["North", "South", "East", "West"])})

    def number_commits(self):
        """Commit numbers rise with time. Edits in one transaction share the same number."""
        self.events.sort(key=lambda e: (e.at, e.transaction, e.position))
        number, last = 0, None
        self.lines = []  # (delivered, json-ready event)
        for event in self.events:
            if event.transaction != last:
                number, last = number + 1, event.transaction
            self.lines.append((event.delivered, to_json(event, number)))
