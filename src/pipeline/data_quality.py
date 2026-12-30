from pyspark import pipelines as dp
from pyspark.sql import functions as F

# One contract. A missing amount should not also be charged as a parse and sign error.
RULES = {
    "MISSING_EVENT": "length(trim(source_event_id)) > 0",
    "MISSING_ORDER": "length(trim(order_id)) > 0",
    "BAD_VERSION": "revision >= 1",
    "INVALID_DATE": "business_day IS NOT NULL",
    "INVALID_TYPE": "event_type IN ('SALE','REFUND')",
    "UNSUPPORTED_CURRENCY": "currency = 'USD'",
    "MISSING_AMOUNT": "amount_text IS NOT NULL AND trim(amount_text) <> ''",
    "INVALID_AMOUNT": """amount_text IS NULL OR trim(amount_text) = '' OR
        (amount IS NOT NULL AND amount_text RLIKE '^-?[0-9]+([.][0-9]{1,2})?$')""",
    "NON_POSITIVE": "amount IS NULL OR amount > 0",
    "MISSING_ORIGINAL_SALE": "event_type <> 'REFUND' OR length(trim(original_sale_id)) > 0",
    "MISSING_LOCATION": "event_type <> 'SALE' OR length(trim(location_id)) > 0",
}
CHECKS = {code: f"coalesce(({sql}), false)" for code, sql in RULES.items()}


@dp.table
@dp.expect_all(CHECKS)
def classified_order_events():
    """Retain every delivery for inspection. The same predicates power expectation metrics and
    the list of failed rules.
    """
    reasons = F.array(*[F.when(~F.expr(test), F.lit(code)) for code, test in CHECKS.items()])
    return (
        spark.readStream.table("landed_order_events")
        .withColumn("rejection_reasons", F.filter(reasons, lambda x: x.isNotNull()))
        .withColumn("is_valid", F.size("rejection_reasons") == 0)
        .withColumn("rule_version", F.lit("v1"))
    )


@dp.table
def clean_order_events():
    """Keep deliveries that passed the field checks. Two valid messages can still describe one
    payment.
    """
    return spark.readStream.table("classified_order_events").where("is_valid")


@dp.table
def quarantined_order_events():
    """Preserve the rejected payload and its reasons. The separate status view tracks subsequent
    corrections.
    """
    return (
        spark.readStream.table("classified_order_events")
        .where("NOT is_valid")
        .withColumn("rejected_at", F.current_timestamp())
    )


@dp.table
@dp.expect_or_drop("keep_valid_only", "is_valid")
def demo_drop():
    """Compare drop metrics with the explicit split. No financial calculation depends on this
    branch.
    """
    return spark.readStream.table("classified_order_events")
