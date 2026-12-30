# Optional additional source for the SAME ETL pipeline, after batch 10.
from pyspark import pipelines as dp


@dp.view
def location_feed():
    """Read one change per location and effective day from the append-only feed."""
    return spark.readStream.table("region_changes")


dp.create_streaming_table("region_history")
dp.create_auto_cdc_flow(
    target="region_history",
    source="location_feed",
    keys=["location_id"],
    sequence_by="effective_day",
    except_column_list=["change_id", "effective_day"],
    stored_as_scd_type=2,
    name="track_location_history",
)


@dp.materialized_view
def sales_as_of():
    """Use a half-open interval so a sale on the change date matches only the new region."""
    return spark.sql("""
        SELECT c.business_day,h.region,sum(c.signed_amount) net_sales
        FROM canonical_order_events c JOIN region_history h
          ON c.location_id=h.location_id AND c.business_day>=h.__START_AT
          AND (c.business_day<h.__END_AT OR h.__END_AT IS NULL)
        GROUP BY c.business_day,h.region
    """)
