"""Local SQL rehearsal. Requires DuckDB. No Spark or Databricks credentials."""

import ast
from collections import Counter
import json
from datetime import date, datetime
from pathlib import Path
import duckdb

ROOT = Path(__file__).resolve().parents[1]


def source(path):
    return (ROOT / path).read_text(encoding="utf8")


def definitions(path, names):
    tree = ast.parse(source(path))
    for node in tree.body:
        if (
            isinstance(node, ast.Assign)
            and isinstance(node.targets[0], ast.Name)
            and node.targets[0].id in names
            or isinstance(node, ast.FunctionDef)
            and node.name in names
        ):
            exec(ast.unparse(node), globals())


definitions(
    "notebooks/01_console.py", {"web", "BATCHES", "POS", "IDENTITIES", "REGIONS", "SCHEMAS"}
)
definitions(
    "notebooks/02_checks.py",
    {"BASE", "B2", "B3", "B5", "B7", "B8", "B10", "GOLD", "COUNTS", "compare", "audit_controls"},
)
definitions("src/pipeline/data_quality.py", {"RULES", "CHECKS"})
db = duckdb.connect()
sql = db.execute


def get(table):
    cursor = sql("SELECT * FROM " + table)
    return [dict(zip([d[0] for d in cursor.description], row)) for row in cursor.fetchall()]


def save(name, q):
    sql(f"CREATE OR REPLACE TABLE {name} AS {q}")


def add(name, rows):
    db.executemany("INSERT INTO " + name + " VALUES (" + ",".join("?" for _ in rows[0]) + ")", rows)


for name, ddl in SCHEMAS.items():
    sql(f"CREATE TABLE {name} ({ddl.replace('STRING','VARCHAR')})")
add("identity_map", IDENTITIES)
add("region_map", REGIONS)
# Read the SQL from each definition in dependency order. No Spark session is needed.
nodes = [
    node
    for name in ("ingestion", "reference_data", "event_resolution", "financial_reporting")
    for node in ast.parse(source(f"src/pipeline/{name}.py")).body
]


def sql_body(function):
    return next(stmt.value.args[0].value for stmt in function.body if isinstance(stmt, ast.Return))


views = {
    n.name: sql_body(n)
    for n in nodes
    if isinstance(n, ast.FunctionDef)
    and any(ast.unparse(d) == "dp.materialized_view" for d in n.decorator_list)
}


# Extract actual projections. Translate Spark JSON and regexp syntax to DuckDB.
def normalize(df, src, fields):
    cols = (
        ",".join(fields)
        .replace("get_json_object", "json_extract_string")
        .replace("STRING", "VARCHAR")
    )
    if src != "web":
        cols = "to_json(t) AS raw_payload," + cols.split(" AS raw_payload,")[1]
    return f"""SELECT delivery_id,batch_id,received_at,'{src}' AS src,{cols},
      try_cast(day_text AS DATE) business_day,try_cast(amount_text AS DECIMAL(18,2)) amount
      FROM {src}_in t"""


class Mock:
    readStream = property(lambda self: self)

    def table(self, x):
        return x


spark = Mock()
for node in nodes:
    if isinstance(node, ast.FunctionDef) and node.name in (
        "web_adapter",
        "website",
        "store",
        "market",
    ):
        node.decorator_list = []
        exec(ast.unparse(node))
for b, items in BATCHES.items():
    for src, d, fields in items:
        row = (d, b, datetime.now(), *fields)
        # Replay insert-only delivery twice against the real landing schema.
        for _ in range(2):
            sql(
                f"MERGE INTO {src}_in t USING (VALUES ({','.join('?' for _ in row)})) s(delivery_id,batch_id,received_at,"
                + ",".join(f"f{i}" for i in range(len(fields)))
                + ") ON t.delivery_id=s.delivery_id WHEN NOT MATCHED THEN INSERT BY POSITION",
                row,
            )
    if b == "3":
        sql("UPDATE region_map SET region='Central' WHERE map_id='shop'")
    if b == "9":
        add("region_map", [("bad", "S", "West")])
    if b == "9fix":
        sql("DELETE FROM region_map WHERE map_id='bad'")
    save(
        "sources",
        " UNION ALL ".join(f"SELECT delivery_id FROM {s}_in" for s in ("web", "pos", "market")),
    )
    save("landed_order_events", " UNION ALL ".join([website(), store(), market()]))
    tests = ",".join(f"CASE WHEN NOT ({v}) THEN '{k}' END" for k, v in CHECKS.items())
    tests = tests.replace("amount_text RLIKE ", "regexp_matches(amount_text,").replace(
        "?$'", "?$')"
    )
    save(
        "classified_order_events",
        f"""SELECT *,list_filter([{tests}], lambda x: x IS NOT NULL) rejection_reasons,
         len(rejection_reasons)=0 AS is_valid FROM landed_order_events""",
    )
    for name in ("clean_order_events", "demo_drop", "quarantined_order_events"):
        save(
            name,
            "SELECT * FROM classified_order_events WHERE is_valid="
            + str(name != "quarantined_order_events"),
        )
    for name, q in views.items():
        save(name, q)
        if name == "checked_regions":
            assert any(r["n"] != 1 for r in get(name)) == (b == "9")
            if b == "9":
                break
    if b == "9":
        print("9 duplicate mapping detected")
        continue
    data = {
        name: get(name)
        for name in [
            "sources",
            "landed_order_events",
            "classified_order_events",
            "clean_order_events",
            "demo_drop",
            "quarantined_order_events",
            *views,
        ]
    }
    issues = audit_controls(b, data)
    assert not issues, (b, issues)
    result = compare(
        GOLD[b],
        [
            (r["business_day"].day, r["region"], r["net_sales"])
            for r in data["net_sales_by_day_region"]
        ],
    )
    assert all(row[-1] == "PASS" for row in result), result
    if b in {"5a", "5b"}:
        refund = next(r for r in data["order_event_resolution_audit"] if r["delivery_id"] == "D008")
        assert refund["batch_id"] == "5a"
        assert refund["sale_amount"] == (None if b == "5a" else 60)
    if b == "6":
        assert sql(
            "SELECT requested_refunds FROM order_event_resolution_audit WHERE delivery_id='D010'"
        ).fetchone() == (110,)
    if b == "8":
        assert sql(
            "SELECT correction_delivery FROM quarantine_status WHERE delivery_id='D007'"
        ).fetchone() == ("D013",)
    print(b, "PASS", sum(GOLD[b].values()))

# Supply the expected SCD intervals locally, then exercise the real as-of join.
# Only Databricks can validate generation of these intervals by AUTO CDC.
sql("CREATE TABLE region_history(location_id VARCHAR,region VARCHAR,__START_AT DATE,__END_AT DATE)")
start, move = date(2026, 1, 1), date(2026, 1, 15)
add(
    "region_history",
    [(l, r, start, move if l == "S" else None) for _, l, r in REGIONS]
    + [("S", "Central", move, None)],
)
hist = ast.parse(source("extensions/history.py"))
query = next(n for n in hist.body if isinstance(n, ast.FunctionDef) and n.name == "sales_as_of")
save("sales_as_of", sql_body(query))
asof = {
    (10, "East"): 80,
    (10, "West"): 150,
    (11, "West"): -40,
    (12, "West"): 60,
    (13, "West"): -20,
    (15, "West"): 115,
    (16, "East"): 25,
}
assert all(
    row[-1] == "PASS"
    for row in compare(
        asof, [(r["business_day"].day, r["region"], r["net_sales"]) for r in get("sales_as_of")]
    )
)
print("as-of join PASS")
assert {
    r[-1]
    for r in compare(
        {(1, "a"): 1, (2, "a"): 2}, [(1, "a", 3), (3, "a", 1), (4, "a", 2), (4, "a", 2)]
    )
} == {"MISSING", "EXTRA", "AMOUNT_MISMATCH", "DUPLICATE_KEY"}
