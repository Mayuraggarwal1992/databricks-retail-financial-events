# Databricks notebook source
# MAGIC %md
# MAGIC **Retail events console** — normal serverless notebook. Run all once per session.
# MAGIC Then use a new cell for each command in the scenario guide. No pipeline starts here.

# COMMAND ----------
import json
from datetime import date, datetime, timezone
from decimal import Decimal
from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "workspace")
CAT = dbutils.widgets.get("catalog").replace("`", "``")
DB = f"`{CAT}`.retail_financial_events"
spark.sql(f"USE CATALOG `{CAT}`")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {DB}")
spark.sql(f"USE SCHEMA {DB}")
print("Pipeline default catalog and schema:", DB)

# COMMAND ----------
SCHEMAS = {
    "web_in": "delivery_id STRING, batch_id STRING, received_at TIMESTAMP, payload STRING",
    "pos_in": """delivery_id STRING, batch_id STRING, received_at TIMESTAMP,
        ticket STRING, receipt STRING, trading_day STRING, branch STRING, cents BIGINT""",
    "market_in": """delivery_id STRING, batch_id STRING, received_at TIMESTAMP,
        export_id STRING, purchase STRING, posted STRING, depot STRING, operation STRING,
        value_usd STRING, parent_sale STRING, revision INT""",
    "identity_map": """src STRING, source_event_id STRING, business_event_id STRING,
        owner_src STRING""",
    "region_map": "map_id STRING, location_id STRING, region STRING",
    "region_changes": "change_id STRING, location_id STRING, region STRING, effective_day DATE",
}
for table, schema in SCHEMAS.items():
    spark.sql(f"CREATE TABLE IF NOT EXISTS {DB}.{table} ({schema}) USING DELTA")


def insert_once(table, rows, key="delivery_id"):
    if not rows:
        return
    frame = spark.createDataFrame(rows, SCHEMAS[table])
    frame.createOrReplaceTempView("retail_stage")
    predicate = " AND ".join(f"t.{k}=s.{k}" for k in key.split())
    spark.sql(f"""MERGE INTO {DB}.{table} t USING retail_stage s
                  ON {predicate} WHEN NOT MATCHED THEN INSERT *""").collect()


# The source event crosswalk is supplied by the order service, independently of amounts.
IDENTITIES = [
    ("web", "WEB-101", "SALE-001", "web"),
    ("pos", "POS-101", "SALE-002", "pos"),
    ("market", "MKT-101", "SALE-003", "market"),
    ("web", "WEB-102", "SALE-003", "market"),
    ("market", "MKT-102", "REF-001", "market"),
    ("market", "MKT-103", "REF-002", "market"),
    ("market", "MKT-104", "REF-003", "market"),
    ("market", "MKT-105", "SALE-004", "market"),
    ("market", "MKT-106", "REF-004", "market"),
    ("web", "WEB-110", "SALE-010", "market"),
    ("market", "MKT-110", "SALE-010", "market"),
    ("web", "WEB-120", "SALE-020", "web"),
    ("web", "WEB-121", "SALE-021", "web"),
    ("web", "WEB-122", "REF-005", "web"),
]
REGIONS = [("home", "W", "East"), ("shop", "S", "West"), ("hub", "M", "West")]
insert_once("identity_map", IDENTITIES, "src source_event_id")
insert_once("region_map", REGIONS, "map_id")
insert_once("region_changes", [(k, l, r, date(2026, 1, 1)) for k, l, r in REGIONS], "change_id")


# COMMAND ----------
def web(event, order, day, loc, amount, **extra):
    return (
        json.dumps(
            dict(
                event=event,
                orderNo=order,
                day=f"2026-01-{day:02}",
                site=loc,
                amount=amount,
                kind="SALE",
                currency="USD",
                version=1,
            )
            | extra,
            sort_keys=True,
        ),
    )


POS = ("POS-101", "ORD-002", "20260110", "S", 5000)
BATCHES = {
    "1": [
        ("web", "D001", web("WEB-101", "ORD-001", 10, "W", "80.00")),
        ("pos", "D002", POS),
        ("market", "D003", ("MKT-101", "ORD-003", "2026-01-10", "M", "SALE", "100", None, 1)),
    ],
    "2": [
        ("web", "D004", web("WEB-102", "ORD-003", 10, "M", "100")),
        ("pos", "D005", POS),
        (
            "market",
            "D006",
            ("MKT-102", "ORD-003", "2026-01-11", None, "REFUND", "30", "SALE-003", 1),
        ),
        (
            "market",
            "D007",
            ("MKT-103", "ORD-003", "2026-01-11", None, "REFUND", None, "SALE-003", 1),
        ),
    ],
    "3": [],
    "4": [],
    "5a": [
        (
            "market",
            "D008",
            ("MKT-104", "ORD-004", "2026-01-13", None, "REFUND", "20", "SALE-004", 1),
        )
    ],
    "5b": [("market", "D009", ("MKT-105", "ORD-004", "2026-01-12", "M", "SALE", "60", None, 1))],
    "6": [
        (
            "market",
            "D010",
            ("MKT-106", "ORD-003", "2026-01-14", None, "REFUND", "80", "SALE-003", 1),
        )
    ],
    "7a": [("web", "D011", web("WEB-110", "ORD-010", 15, "M", "120"))],
    "7b": [("market", "D012", ("MKT-110", "ORD-010", "2026-01-15", "M", "SALE", "115", None, 1))],
    "8": [
        (
            "market",
            "D013",
            ("MKT-103", "ORD-003", "2026-01-11", None, "REFUND", "10", "SALE-003", 2),
        )
    ],
    "9": [],
    "9fix": [],
    "10": [
        ("web", "D014", web("WEB-120", "ORD-020", 16, "W", "25", promotion_code="NEWYEAR20")),
        ("web", "D015", web("WEB-121", "ORD-021", 16, "W", {"units": 45})),
        ("web", "D016", web("WEB-122", "ORD-022", 16, None, None, kind="REFUND", currency="EUR")),
    ],
    "history": [],
}


def deliver(batch):
    b = str(batch).lower()
    items = BATCHES[b]
    now = datetime.now(timezone.utc)
    for src in ("web", "pos", "market"):
        insert_once(src + "_in", [(d, b, now, *fields) for s, d, fields in items if s == src])
    if b == "3":
        spark.sql(
            f"UPDATE {DB}.region_map SET region='Central' WHERE map_id='shop' AND region='West'"
        )
    if b == "9":
        insert_once("region_map", [("bad", "S", "West")], "map_id")
    if b == "9fix":
        spark.sql(f"DELETE FROM {DB}.region_map WHERE map_id='bad'")
    if b == "history":
        insert_once("region_changes", [("move", "S", "Central", date(2026, 1, 15))], "change_id")
    print("Requested", b, [d for _, d, _ in items], "• pipeline has NOT been started")
    display(
        spark.sql(
            " UNION ALL ".join(
                f"SELECT '{s}' src, delivery_id,batch_id,received_at FROM {DB}.{s}_in"
                for s in ("web", "pos", "market")
            )
            + " ORDER BY delivery_id"
        )
    )


# COMMAND ----------
# MAGIC %md
# MAGIC In a new cell run `deliver("1")`. Start the pipeline separately.
