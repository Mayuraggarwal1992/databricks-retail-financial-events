# Scenario guide

All inline Python commands in this file run in new cells of **02_checks** after Run All. Follow [setup](../README.md) first. For each stage run the delivery command, start one **normal triggered update** in the pipeline UI, wait, then run the check. Stop on unexpected differences. Use `inspect_batch("2", show=False)` for a shorter check. Each command observes today's cumulative state. Capture results before advancing.

After **every** update record update ID, status, rows processed per flow, rule failures, and planning messages for both canonical and Gold. Use `evidence()` or `evidence("paste-update-id")`. The [operations guide](../docs/operations.md) explains the evidence. A successful notebook check on unchanged data alone cannot prove a new update ran.

| Deliver | After the update | Raw | Clean | Quarantine | Canonical | Net USD |
|---|---|---:|---:|---:|---:|---:|
| `deliver("1")` | `inspect_batch("1")` | 3 | 3 | 0 | 3 | 230 |
| `deliver("2")` | `inspect_batch("2")` | 7 | 6 | 1 | 4 | 200 |
| `deliver("3")` | `inspect_batch("3")` | 7 | 6 | 1 | 4 | 200 |
| `deliver("4")` | `inspect_batch("4")` | 7 | 6 | 1 | 4 | 200 |
| `deliver("5a")` | `inspect_batch("5a")` | 8 | 7 | 1 | 4 | 200 |
| `deliver("5b")` | `inspect_batch("5b")` | 9 | 8 | 1 | 6 | 240 |
| `deliver("6")` | `inspect_batch("6")` | 10 | 9 | 1 | 6 | 240 |
| `deliver("7a")` | `inspect_batch("7a")` | 11 | 10 | 1 | 7 | 360 |
| `deliver("7b")` | `inspect_batch("7b")` | 12 | 11 | 1 | 7 | 355 |
| `deliver("8")` | `inspect_batch("8")` | 13 | 12 | 1 | 8 | 345 |
| `deliver("9")` | **Expect failure**. Inspect checked_regions | 13 | — | — | — | Block |
| `deliver("9fix")` | `inspect_batch("9fix")` | 13 | 12 | 1 | 8 | 345 |
| `deliver("10")` | `inspect_batch("10")` | 16 | 13 | 3 | 9 | 370 |

## Batch 1 · establish trust in ingestion

**Ask the POS owner** whether 5000 means dollars or cents. A perfectly parsed number can be wrong by a factor of 100. The website sends JSON, POS sends cents and compact dates, marketplace sends export fields and decimal text. Compare D002 in pos_in to its normalized row. The store owns unit conversion semantics. The platform implements them in one adapter.

Confirm the three named flows feed one target. Each delivery appears once, even if you delivered 1 twice. D001 is $80 East, D002 $50 West, D003 $100 West. Check the arithmetic before reading the PASS line. January 10 West has two contributions. No refund, pending record or quarantine row exists.

## Batch 2 · distinguish four kinds of evidence

Before updating, predict which IDs will disappear from canonical. After the update compare the following projections with the displayed tables. All dates below are in January 2026.

### Raw and valid

| ID | Source event | Order | Day | Kind | Raw amount | Valid | Explanation |
|---|---|---|---:|---|---|---|---|
| D001 | web WEB-101 | ORD-001 | 10 | SALE | 80.00 | Yes | Own website sale |
| D002 | pos POS-101 | ORD-002 | 10 | SALE | 5000 cents | Yes | First store delivery |
| D003 | market MKT-101 | ORD-003 | 10 | SALE | 100 | Yes | Owner of SALE-003 |
| D004 | web WEB-102 | ORD-003 | 10 | SALE | 100 | Yes | Website mirror |
| D005 | pos POS-101 | ORD-002 | 10 | SALE | 5000 cents | Yes | Physical retry |
| D006 | market MKT-102 | ORD-003 | 11 | REFUND | 30 | Yes | References SALE-003 |
| D007 | market MKT-103 | ORD-003 | 11 | REFUND | null | No | Amount absent |

Clean contains D001–D006. In classified, inspect is_valid and rejection_reasons. In quarantine find D007 with [MISSING_AMOUNT], its original payload and rule version. In quarantine_status it is OPEN. The marketplace team must correct it. Do not silently turn missing money into zero.

### Canonical

| Event | Delivery | Order | Day | Location | Signed USD |
|---|---|---|---:|---|---:|
| SALE-001 | D001 | ORD-001 | 10 | W | +80 |
| SALE-002 | D002 | ORD-002 | 10 | S | +50 |
| SALE-003 | D003 | ORD-003 | 10 | M | +100 |
| REF-001 | D006 | ORD-003 | 11 | M | −30 |

Audit D005 points to D002 as SOURCE_RETRY. D004 points to D003 as NON_AUTHORITATIVE_COPY. Both passed quality. D006 has no incoming location. Its linked sale supplies M. Refund and sale share an order but have distinct business event IDs. Deduplicating by order would lose money movements.

### Gold across the first four updates

| Day | Region | 1 | 2 | 3 | 4 |
|---|---|---:|---:|---:|---:|
| 10 | East | 80 | 80 | 80 | 80 |
| 10 | West | 150 | 150 | 100 | 100 |
| 10 | Central | absent | absent | 50 | 50 |
| 11 | West | absent | −30 | −30 | −30 |

Verify 7 = 4 accepted + 1 retry + 1 mirror + 1 rejected. Compare the Expectations tab of classified with demo_drop. One violation is retained upstream and excluded on the demonstration branch. The clean branch uses explicit routing. The same delivery can appear in multiple monitoring counters. Check each dataset separately.

**Optional publication experiment.** Before stage 3, after a successful check, run this in **02_checks, Python**. It freezes a named management report for the later close comparison. Use once in a fresh schema.

```python
spark.sql(f"""CREATE TABLE IF NOT EXISTS {DB}.published_b2 USING DELTA AS
              SELECT * FROM {DB}.net_sales_by_day_region""")
```

## Batch 3 · correct a dimension

**Ask the location steward** whether the store moved or a code was wrong. Here the code was wrong. Change only map_id shop. The marketplace stays in West. No delivery should appear. Compare region_map, checked_regions and Gold.

D002 still has S, and D006 still has M. Only the grouping of D002 changes. The new Central row and the $50 decrease in West offset. Check the planning message for Gold. A full recomputation is a legitimate outcome. A streaming static lookup during original ingestion would leave old rows stale.

If you saved published_b2, run in **02_checks, Python** now. Expect −50 West and +50 Central, total zero.

```python
display(spark.sql(f"""
 SELECT business_day,region,coalesce(n.net_sales,0)-coalesce(p.net_sales,0) movement
 FROM {DB}.published_b2 p FULL OUTER JOIN {DB}.net_sales_by_day_region n
 USING (business_day,region)
 WHERE coalesce(n.net_sales,0)<>coalesce(p.net_sales,0)"""))
```

## Batch 4 · prove repeatability and break the control

Stage 4 writes nothing. Start the update anyway. Compare the new update ID against stage 3 and inspect source progress. All four Gold keys and counts must match. Then run `inspect_batch("4", wrong=True, show=False)`. It deliberately raises AssertionError. January 10 West expects 110, actual 100, actual minus expected −10.

Run `trace(10,"West")`. D003 contributes 100. Find D004 in the audit and check its winner. Run `trace(10,"Central")` to locate D002. Check D006 on January 11. No $10 sale is missing. The intentional error lives in the expected value. Run `inspect_batch("4", show=False)` again. The negative test never modifies Gold.

**Control lesson.** A missing key differs from a row with zero dollars. The comparison retains both sides, flags duplicate keys before comparing amounts, and performs a separate canonical total check. In a real dispute consult processor settlements as independent evidence before changing a control.

## Batches 5a and 5b · late sale

**Payments Operations** asks whether the January 13 refund D008 is malformed. Its sale reference is present. The referenced row is absent. Keep it clean and PENDING_SALE. Do not infer a region or start a customer remediation ticket for malformed data.

After 5a, find D008 in pending and no new Gold row. After 5b, D009 brings the January 12 $60 sale. Expect West +60 on the 12th and −20 on the 13th. Pending returns to zero. One new delivery caused two accepted events. The old refund did not pass through the stream a second time. Decide with Operations how long to wait before escalating unmatched references.

## Batch 6 · over-refund

**Finance Risk** requires a cap at the original sale. D010 requests $80 on January 14. Earlier requests total $30, leaving $70. The audit shows sale_amount 100 and requested_refunds 110. Hold the entire $80. No January 14 Gold row, no new structural quarantine. Never silently pay $70 or change a request.

Find HOLD_REFUND in the audit. This policy freezes later requests for that sale once the running total breaches the cap. It orders by business day and event ID. A production processor should supply a settlement sequence. This report flags exposure and cannot authorize or prevent disbursement.

## Batches 7a and 7b · provisional ownership

**Marketplace Operations** owns price for SALE-010. Finance permits provisional reporting. After 7a find D011 with provisional true, January 15 West $120. After 7b D012 replaces it with $115. The canonical count stays at seven. Inspect amount_conflict on the winner and the suppressed copy. Check the $5 decrease. Ask whether both systems measured gross payment or one included a fee before treating this as a defect. Finance must decide whether provisional data can be published at close.

## Batch 8 · resolve a quarantine ticket

The marketplace supplies D013, MKT-103 revision 2, $10. Original D007 remains rejected. Find RESOLVED and correction_delivery D013 in quarantine_status. January 11 West changes from −30 to −40. D010 now shows $120 requested cumulatively and remains held. Repeat `deliver("8")` and run another normal update if desired. D013 must contribute once.

Distinguish the historic count of bad deliveries (one) from open tickets (zero). If the producer simply changed bytes under the same valid revision, the immutable_revision gate would require investigation.

## Batch 9 and 9fix · fail, diagnose and recover

The driver adds a second mapping for S. Inspect the following **02_checks Python** query after delivery, before update.

```python
display(spark.sql(f"""SELECT c.business_event_id,c.signed_amount,r.region
 FROM {DB}.canonical_order_events c JOIN {DB}.region_map r ON c.location_id=r.location_id
 WHERE c.location_id='S'"""))
```

The unsafe join returns D002's sale twice. Naive net would rise from 345 to 395. Run the normal update. Expect checked_regions to fail one_region_per_location. Inspect the failed flow, input group and error details. A prior Gold snapshot may still be readable. Block publication. If the gate does not fail, stop and check the pipeline's default schema and dependency graph.

The steward authorizes removal of the injected row only. Run `deliver("9fix")`, then a normal update and `inspect_batch("9fix")`. Verify one S mapping and $345. Capture failed and recovered update IDs. No checkpoint reset is needed.

## Batch 10 · producer evolution and multi-rule rejection

**Web engineering** adds promotion_code on D014. Look inside raw_payload. The contracted fields still parse, so January 16 East gains $25. D015 changes amount to an object. try_cast returns null and INVALID_AMOUNT records a parse failure. D016 has no amount, no parent and currency EUR. Expect three codes on this one delivery.

Two new rejects, four rule violations in the classifier for these new rows, three historical quarantine records, two open tickets. Gold now contains January 10 East 80, Central 50, West 100, January 11 West −40, January 12 West 60, January 13 West −20, January 15 West 115 and January 16 East 25. Total 370.

The Delta envelope schema stayed stable. This tests payload drift. A physical column rename in a streaming Delta source is a separate migration exercise. Continue with [Operations and extensions](../docs/operations.md).
