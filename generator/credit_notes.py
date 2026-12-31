"""Free-text reasons, written the way busy billing staff type them. The label is the hidden answer."""

REASONS = {
    "late cancellation": [
        "cust says seats removed in {month}, still charged",
        "cancelled {n} users last month but bill not updated",
        "client closed 2 branches, asked to stop {n} licences frm {month}",
        "cancellation mail recd on time, we processed late. adj given",
        "downgrade req raised in {month} not actioned, credit for diff",
        "customer had already given notice, billed full month by mistake",
    ],
    "pricing error": [
        "rate as per PO is lower, corrected",
        "old rate card applied, diff credited",
        "discount promised by sales not applied in {month} inv",
        "billed at list price instead of agreed price",
        "price mismatch with signed order form, {n}% diff",
        "wrong slab used for {n} seats",
    ],
    "service outage": [
        "SLA credit - system down {n} hrs in {month}",
        "login not working for 2 days, cust escalated",
        "downtime on 14th, credit as per contract clause",
        "reports module unavailable most of {month}",
        "performance issue ticket open {n} days, service credit approved",
        "app was not accessible during month end closing",
    ],
    "duplicate charge": [
        "charged twice for {month}",
        "same inv raised again, one reversed",
        "double billing for {n} seats, adjusted",
        "autopay ran two times, part credit",
        "already paid under earlier invoice no.",
    ],
    "goodwill": [
        "one time gesture, long standing client",
        "approved by RM to retain customer",
        "festival offer adjustment as discussed with client",
        "courtesy credit for slow onboarding support",
        "relationship credit, renewal due next month",
    ],
    "unknown": [
        "as discussed",
        "adj",
        "per mail",
        "see ticket #{ticket}",
        "ok by finance",
    ],
}

TYPOS = [("customer", "custmer"), ("credit", "crdit"), ("charged", "chrged"), ("billed", "biled"), ("invoice", "invoce")]


def write_reason(rng, period):
    label = rng.choice(list(REASONS))
    text = rng.choice(REASONS[label]).format(
        month=f"{period:%b}", n=rng.randint(3, 40), ticket=rng.randint(10000, 99999))
    if rng.random() < 0.15:
        text = text.replace(*rng.choice(TYPOS))
    if rng.random() < 0.10:
        text = text.upper()
    return text, label
