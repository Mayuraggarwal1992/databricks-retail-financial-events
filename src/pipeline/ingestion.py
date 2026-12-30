from pyspark import pipelines as dp
from pyspark.sql import functions as F

# One row per delivery. Keep retries here so Operations can trace them later.
dp.create_streaming_table("landed_order_events")


def normalize(df, src, fields):
    """Preserve the text alongside parsed values so a missing amount and a failed cast can be
    diagnosed separately.
    """
    return (
        df.selectExpr("delivery_id", "batch_id", "received_at", f"'{src}' AS src", *fields)
        .withColumn("business_day", F.expr("try_cast(day_text AS DATE)"))
        .withColumn("amount", F.expr("try_cast(amount_text AS DECIMAL(18,2))"))
    )


def web_adapter(df):
    def field(key, alias):
        return f"get_json_object(payload, '$.{key}') AS {alias}"

    return normalize(
        df,
        "web",
        [
            "payload AS raw_payload",
            field("event", "source_event_id"),
            field("orderNo", "order_id"),
            field("day", "day_text"),
            field("site", "location_id"),
            field("kind", "event_type"),
            field("amount", "amount_text"),
            field("parent", "original_sale_id"),
            field("currency", "currency"),
            "try_cast(get_json_object(payload,'$.version') AS INT) AS revision",
        ],
    )


@dp.append_flow(target="landed_order_events", name="website_deliveries")
def website():
    """Keep the original JSON. Extract only the fields covered by the website contract."""
    return web_adapter(spark.readStream.table("web_in"))


@dp.append_flow(target="landed_order_events", name="store_arrivals")
def store():
    """POS sends integer cents and compact trading dates. Convert 5000 to 50.00 before joining
    the other channels.
    """
    return normalize(
        spark.readStream.table("pos_in"),
        "pos",
        [
            "to_json(struct(ticket,receipt,trading_day,branch,cents)) AS raw_payload",
            "ticket AS source_event_id",
            "receipt AS order_id",
            "concat(substr(trading_day,1,4),'-',substr(trading_day,5,2),'-',substr(trading_day,7,2)) AS day_text",
            "branch AS location_id",
            "'SALE' AS event_type",
            "cast(cast(cents * 0.01 AS DECIMAL(20,2)) AS STRING) AS amount_text",
            "cast(NULL AS STRING) AS original_sale_id",
            "'USD' AS currency",
            "1 AS revision",
        ],
    )


@dp.append_flow(target="landed_order_events", name="marketplace_exports")
def market():
    """A refund may have no depot. Its parent_sale identifies the payment that supplies the
    location later.
    """
    return normalize(
        spark.readStream.table("market_in"),
        "market",
        [
            "to_json(struct(export_id,purchase,posted,depot,operation,value_usd,parent_sale,revision)) AS raw_payload",
            "export_id AS source_event_id",
            "purchase AS order_id",
            "posted AS day_text",
            "depot AS location_id",
            "operation AS event_type",
            "value_usd AS amount_text",
            "parent_sale AS original_sale_id",
            "'USD' AS currency",
            "revision",
        ],
    )
