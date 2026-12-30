from pyspark import pipelines as dp


@dp.materialized_view
def canonical_order_events():
    """Publish one row per accepted business event. Apply the refund sign once and keep the
    original sale location.
    """
    return spark.sql("""
      SELECT business_event_id, order_id, event_type, original_sale_id, business_day,
        sale_location AS location_id, delivery_id, src, source_event_id, provisional, amount_conflict,
        cast(CASE WHEN event_type='REFUND' THEN -amount ELSE amount END AS DECIMAL(18,2)) signed_amount
      FROM order_event_resolution_audit
      WHERE decision='ACCEPTED'
    """)


@dp.materialized_view
def net_sales_by_day_region():
    """Use the current mapping so a correction can move historical sales. Refunds keep their own
    business day.
    """
    return spark.sql("""
      SELECT c.business_day, g.region, SUM(c.signed_amount) AS net_sales
      FROM canonical_order_events c
      JOIN checked_regions g ON c.location_id=g.location_id
      GROUP BY c.business_day, g.region
    """)
