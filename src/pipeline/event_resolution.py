from pyspark import pipelines as dp


@dp.materialized_view
@dp.expect_or_fail("immutable_revision", "variants=1")
def ranked_candidates():
    """Keep one row per clean delivery, including excluded copies. Resolve revisions within a source
    before comparing sources.
    """
    return spark.sql("""
    -- Retries must carry the same payload for a given revision.
    WITH revisions AS (
      SELECT src, source_event_id, revision, count(distinct raw_payload) variants
      FROM clean_order_events GROUP BY src, source_event_id, revision
    ), attempts AS (
      -- Stable delivery IDs break ties even if a replay changes arrival order.
      SELECT c.*, v.variants, i.business_event_id, i.owner_src,
        row_number() OVER (PARTITION BY c.src, c.source_event_id, c.revision ORDER BY delivery_id) attempt_no,
        max(c.revision) OVER (PARTITION BY c.src, c.source_event_id) latest_valid
      FROM clean_order_events c JOIN revisions v USING (src, source_event_id, revision)
      LEFT JOIN checked_identity i ON c.src=i.src AND c.source_event_id=i.source_event_id
    ), current_copies AS (
      -- Prefer the owner. If it is late, pick a deterministic provisional copy.
      SELECT delivery_id,
        first_value(delivery_id) OVER (PARTITION BY business_event_id
          ORDER BY CASE WHEN src=owner_src THEN 0 ELSE 1 END, src, source_event_id, delivery_id) winner,
        min(amount) OVER (PARTITION BY business_event_id) <>
          max(amount) OVER (PARTITION BY business_event_id) amount_conflict
      FROM attempts
      WHERE attempt_no = 1 AND revision = latest_valid AND business_event_id IS NOT NULL
    ), winners AS (
      -- Attach the winner to every attempt, including earlier versions.
      SELECT DISTINCT r.business_event_id, p.winner, p.amount_conflict
      FROM current_copies p JOIN attempts r ON p.delivery_id=r.delivery_id
    )
    SELECT r.*, w.winner, w.amount_conflict,
      CASE WHEN attempt_no>1 THEN 'SOURCE_RETRY'
           WHEN revision<latest_valid THEN 'SUPERSEDED'
           WHEN r.business_event_id IS NULL THEN 'PENDING_IDENTITY'
           WHEN r.delivery_id<>w.winner THEN 'NON_AUTHORITATIVE_COPY'
           ELSE 'CANDIDATE' END AS initial_decision
    FROM attempts r LEFT JOIN winners w ON r.business_event_id=w.business_event_id
    """)


@dp.materialized_view
def order_event_resolution_audit():
    """Decide which candidates can be reported now. Revisit earlier refunds when a sale or
    location becomes available.
    """
    return spark.sql("""
    WITH candidates AS (
      SELECT * FROM ranked_candidates WHERE initial_decision='CANDIDATE'
    ), sales AS (
      SELECT c.business_event_id sale_id, c.order_id sale_order, c.business_day sale_day,
             c.location_id sale_location, c.amount sale_amount
      FROM candidates c WHERE event_type='SALE'
    ), linked AS (
      -- A sale links to itself. A missing parent must leave the refund visible.
      SELECT c.delivery_id, c.business_event_id, c.event_type, c.business_day, c.amount,
             s.sale_id, s.sale_location, s.sale_amount,
        CASE WHEN s.sale_id IS NULL THEN 'PENDING_SALE'
             WHEN s.sale_order<>c.order_id OR s.sale_day>c.business_day THEN 'BAD_SALE_LINK'
             WHEN g.location_id IS NULL THEN 'PENDING_REGION'
             ELSE 'LINKED' END AS link_status
      FROM candidates c LEFT JOIN sales s
        ON s.sale_id = CASE WHEN c.event_type = 'SALE' THEN c.business_event_id
                            ELSE c.original_sale_id END
      LEFT JOIN checked_regions g ON s.sale_location=g.location_id
    ), balances AS (
      -- Include held requests in the running total. A breach freezes later requests.
      SELECT *,
        SUM(CASE WHEN event_type = 'REFUND' AND link_status = 'LINKED'
                 THEN amount ELSE 0 END)
        OVER (PARTITION BY sale_id ORDER BY business_day, business_event_id
              ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) requested_refunds
      FROM linked
    )
    -- Keep retries and mirrors in the audit even though they skipped the window.
    SELECT r.*, b.sale_location, b.sale_amount, b.requested_refunds,
      coalesce(r.src<>r.owner_src AND r.delivery_id=r.winner, false) provisional,
      CASE WHEN r.initial_decision<>'CANDIDATE' THEN r.initial_decision
           WHEN b.link_status <> 'LINKED' THEN b.link_status
           WHEN r.event_type='REFUND' AND b.requested_refunds>b.sale_amount THEN 'HOLD_REFUND'
           ELSE 'ACCEPTED' END decision
    FROM ranked_candidates r LEFT JOIN balances b ON r.delivery_id=b.delivery_id
    """)


@dp.materialized_view
def pending_order_events():
    """Show only unresolved dependencies. A matched refund leaves this view on refresh without
    another delivery.
    """
    return spark.sql("""SELECT * FROM order_event_resolution_audit
      WHERE decision IN ('PENDING_IDENTITY','PENDING_SALE','PENDING_REGION')""")


@dp.materialized_view
def quarantine_status():
    """Keep one row per rejected delivery. A later accepted revision of the same source event
    closes the ticket.
    """
    return spark.sql("""
      SELECT q.delivery_id, q.source_event_id, q.rejection_reasons,
             max(a.delivery_id) correction_delivery,
             CASE WHEN count(a.delivery_id)>0 THEN 'RESOLVED' ELSE 'OPEN' END status
      FROM quarantined_order_events q LEFT JOIN order_event_resolution_audit a
        ON a.src=q.src AND a.source_event_id=q.source_event_id AND a.revision>q.revision
          AND a.decision='ACCEPTED'
      GROUP BY q.delivery_id, q.source_event_id, q.rejection_reasons
    """)
