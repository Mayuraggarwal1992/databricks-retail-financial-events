from pyspark import pipelines as dp


@dp.materialized_view
@dp.expect_or_fail(
    "one_region_per_location", "n = 1 AND region IS NOT NULL AND location_id IS NOT NULL"
)
def checked_regions():
    """Group by location before joining to money. MIN carries the sole region and the
    expectation rejects every ambiguous group.
    """
    return spark.sql("""
        SELECT location_id, MIN(region) AS region, COUNT(*) AS n
        FROM region_map
        GROUP BY location_id
    """)


@dp.materialized_view
@dp.expect_or_fail(
    "one_identity", "n=1 AND owners=1 AND owner_src IS NOT NULL AND business_event_id IS NOT NULL"
)
def checked_identity():
    """Check both directions. Each local event maps once, and all copies of one business event
    agree on the owner.
    """
    return spark.sql("""
      WITH mappings AS (
        SELECT src, source_event_id, MIN(business_event_id) AS business_event_id,
               MIN(owner_src) AS owner_src, COUNT(*) AS n
        FROM identity_map GROUP BY src, source_event_id
      ), ownership AS (
        SELECT business_event_id, count(distinct owner_src) owners FROM identity_map GROUP BY business_event_id
      )
      SELECT m.*, o.owners
      FROM mappings m
      LEFT JOIN ownership o ON m.business_event_id = o.business_event_id
    """)
