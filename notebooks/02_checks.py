# Databricks notebook source
# MAGIC %md
# MAGIC **Checks** — normal serverless notebook, same folder as 01_console. Run all to define helpers.
# MAGIC The included console recreates missing setup objects only. It never delivers orders.

# COMMAND ----------
# MAGIC %run ./01_console

# COMMAND ----------
# Independent hand-authored controls. Expected Gold never reads mappings or actual activity.
BASE = {(10, "East"): 80, (10, "West"): 150}
B2 = BASE | {(11, "West"): -30}
B3 = {(10, "East"): 80, (10, "Central"): 50, (10, "West"): 100, (11, "West"): -30}
B5 = B3 | {(12, "West"): 60, (13, "West"): -20}
B7 = B5 | {(15, "West"): 115}
B8 = B7 | {(11, "West"): -40}
B10 = B8 | {(16, "East"): 25}
GOLD = {
    "1": BASE,
    "2": B2,
    "3": B3,
    "4": B3,
    "5a": B3,
    "5b": B5,
    "6": B5,
    "7a": B5 | {(15, "West"): 120},
    "7b": B7,
    "8": B8,
    "9fix": B8,
    "10": B10,
    "history": B10,
}
# last delivery, quarantine, canonical, open, pending, held, provisional, accepted conflicts
COUNTS = {
    "1": (3, 0, 3, 0, 0, 0, 0, 0),
    "2": (7, 1, 4, 1, 0, 0, 0, 0),
    "3": (7, 1, 4, 1, 0, 0, 0, 0),
    "4": (7, 1, 4, 1, 0, 0, 0, 0),
    "5a": (8, 1, 4, 1, 1, 0, 0, 0),
    "5b": (9, 1, 6, 1, 0, 0, 0, 0),
    "6": (10, 1, 6, 1, 0, 1, 0, 0),
    "7a": (11, 1, 7, 1, 0, 1, 1, 0),
    "7b": (12, 1, 7, 1, 0, 1, 0, 1),
    "8": (13, 1, 8, 0, 0, 1, 0, 1),
    "9fix": (13, 1, 8, 0, 0, 1, 0, 1),
    "10": (16, 3, 9, 2, 0, 1, 0, 1),
    "history": (16, 3, 9, 2, 0, 1, 0, 1),
}
from collections import Counter


def compare(expected, rows):
    actual = {}
    for day, region, value in rows:
        actual.setdefault((day, region), []).append(value)
    out = []
    for k in sorted(set(expected) | set(actual), key=str):
        values = actual.get(k, [])
        e = expected.get(k)
        a = values[0] if values else None
        status = (
            "DUPLICATE_KEY"
            if len(values) > 1
            else (
                "MISSING"
                if not values
                else "EXTRA" if k not in expected else "AMOUNT_MISMATCH" if a != e else "PASS"
            )
        )
        out.append((*k, e, a, None if a is None or e is None else a - e, status))
    return out


def audit_controls(b, data):
    n, q, c, opened, pending, held, provisional, conflict = COUNTS[b]
    issues = []

    def check(label, got, want):
        if got != want:
            issues.append(f"{label}: observed {got}, expected {want}")

    def ids(name):
        return Counter(r["delivery_id"] for r in data[name])

    expected = Counter(f"D{i:03}" for i in range(1, n + 1))
    for name in ("sources", "landed_order_events", "classified_order_events"):
        check(name, ids(name), expected)
    clean = ids("clean_order_events")
    bad = ids("quarantined_order_events")
    check("quarantined count", sum(bad.values()), q)
    check("clean + rejected", clean + bad, expected)
    check("drop demo", ids("demo_drop"), clean)
    check("audit coverage", ids("order_event_resolution_audit"), clean)
    check("ticket coverage", ids("quarantine_status"), bad)
    check("open", sum(r["status"] == "OPEN" for r in data["quarantine_status"]), opened)
    check("pending", len(data["pending_order_events"]), pending)
    reasons = {
        "D007": {"MISSING_AMOUNT"},
        "D015": {"INVALID_AMOUNT"},
        "D016": {"MISSING_AMOUNT", "UNSUPPORTED_CURRENCY", "MISSING_ORIGINAL_SALE"},
    }
    check(
        "quarantine reasons",
        {r["delivery_id"]: set(r["rejection_reasons"]) for r in data["quarantined_order_events"]},
        {k: v for k, v in reasons.items() if k in expected},
    )
    disposition = {"D004": "NON_AUTHORITATIVE_COPY", "D005": "SOURCE_RETRY", "D010": "HOLD_REFUND"}
    if b == "5a":
        disposition["D008"] = "PENDING_SALE"
    if n >= 12:
        disposition["D011"] = "NON_AUTHORITATIVE_COPY"
    wanted = {i: disposition.get(i, "ACCEPTED") for i in expected if i not in reasons}
    check(
        "decisions",
        {r["delivery_id"]: r["decision"] for r in data["order_event_resolution_audit"]},
        wanted,
    )
    check(
        "held",
        sum(r["decision"] == "HOLD_REFUND" for r in data["order_event_resolution_audit"]),
        held,
    )
    canon = data["canonical_order_events"]
    check(
        "accepted IDs",
        ids("canonical_order_events"),
        Counter(i for i, v in wanted.items() if v == "ACCEPTED"),
    )
    check("canonical count", len(canon), c)
    check("distinct business events", len({r["business_event_id"] for r in canon}), c)
    check("provisional", sum(bool(r["provisional"]) for r in canon), provisional)
    check("amount conflicts", sum(bool(r["amount_conflict"]) for r in canon), conflict)
    check("signed canonical total", sum(r["signed_amount"] for r in canon), sum(GOLD[b].values()))
    return issues


# COMMAND ----------
TABLES = [
    "landed_order_events",
    "classified_order_events",
    "clean_order_events",
    "quarantined_order_events",
    "demo_drop",
    "order_event_resolution_audit",
    "pending_order_events",
    "quarantine_status",
    "canonical_order_events",
    "net_sales_by_day_region",
]


def inspect_batch(batch, wrong=False, show=True):
    b = str(batch).lower()
    if b not in GOLD:
        raise ValueError("Use a successful stage. For 9 inspect the failure and run 9fix.")
    # Driver collection is intentional for these 16 deliveries only.
    data = {
        "sources": [
            r.asDict()
            for src in ("web", "pos", "market")
            for r in spark.table(f"{DB}.{src}_in").select("delivery_id").collect()
        ]
    }
    for name in TABLES:
        frame = spark.table(f"{DB}.{name}")
        if show:
            print(name)
            display(
                frame.orderBy(
                    *(["business_day", "region"] if name == TABLES[-1] else ["delivery_id"])
                )
            )
        data[name] = [r.asDict() for r in frame.collect()]
    expected = {(date(2026, 1, d), reg): Decimal(v) for (d, reg), v in GOLD[b].items()}
    if wrong:
        expected[(date(2026, 1, 10), "West")] += 10
    rows = compare(
        expected, [(r["business_day"], r["region"], r["net_sales"]) for r in data[TABLES[-1]]]
    )
    display(
        spark.createDataFrame(
            rows,
            """business_day DATE, region STRING, expected DECIMAL(38,2),
           actual DECIMAL(38,2), actual_minus_expected DECIMAL(38,2), status STRING""",
        )
    )
    issues = audit_controls(b, data)
    n, q, c, *_ = COUNTS[b]
    print(
        f"Expected raw {n}, clean {n-q}, quarantine {q}, canonical {c}. Actual:",
        *(len(data[x]) for x in (TABLES[0], TABLES[2], TABLES[3], TABLES[8])),
    )
    print("Actual decisions", Counter(r["decision"] for r in data[TABLES[5]]))
    errors = [r for r in rows if r[-1] != "PASS"]
    if errors or issues:
        raise AssertionError((errors, issues))
    print("PASS • stage", b, "• net USD", sum(expected.values()))


def evidence(update_id=None):
    log = spark.sql(
        f"""SELECT timestamp, origin.update_id AS update_id,origin.flow_name AS flow,
        event_type, message, details,
        get_json_object(details,'$.flow_progress.metrics') AS metrics,
        get_json_object(details,'$.flow_progress.data_quality.expectations') AS expectations
        FROM event_log(TABLE({DB}.landed_order_events))
        WHERE event_type IN ('planning_information','flow_progress','update_progress','create_update')"""
    )
    if update_id:
        log = log.filter(F.col("update_id") == update_id)
    display(log.orderBy(F.desc("timestamp")).limit(500))
    display(log.filter("event_type='planning_information'").orderBy(F.desc("timestamp")).limit(100))


def trace(day, region):
    display(
        spark.sql(
            f"""SELECT c.*,g.region,a.winner,a.decision,a.raw_payload
        FROM {DB}.canonical_order_events c JOIN {DB}.checked_regions g USING(location_id)
        JOIN {DB}.order_event_resolution_audit a ON c.delivery_id=a.delivery_id
        WHERE c.business_day=:day AND g.region=:region""",
            args={"day": date(2026, 1, int(day)), "region": region},
        )
    )


# COMMAND ----------
# MAGIC %md
# MAGIC After a successful update, run `inspect_batch("1")` in a new cell. Use `evidence()` separately.
