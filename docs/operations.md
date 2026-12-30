# Operating the pipeline

## Read the update before interpreting the numbers

Run `evidence()` in **02_checks** as the pipeline owner. Copy the update ID from update_progress and rerun with `evidence("your-id")`. The first display shows event types, flows, status messages, nested metrics, expectations and raw details. The second isolates planning messages. Use a specific ID to avoid mixing attempts. On limited permissions inspect the pipeline UI as the owner. The [event_log table function](https://docs.databricks.com/aws/en/sql/language-manual/functions/event_log) is owner-restricted.

1. Confirm the update completed and includes the intended flows. A preview, validation or partial refresh is insufficient evidence.
2. In flow_progress inspect the three append flow names. For Batch 2 expect one new web delivery, one POS delivery and two market deliveries. Compare source and output metrics at the appropriate granularity. Distinguish per-microbatch counts from cumulative table sizes. Repeated progress messages are not independent batches.
3. In the UI select classified_order_events and its Expectations tab. Confirm MISSING_AMOUNT for Batch 2. Inspect demo_drop separately. At stage 9 look at the failed checked_regions flow and its error. No failed-row metric is required to prove a failing constraint fired.
4. In planning_information locate canonical_order_events and net_sales_by_day_region by flow or message. Record the actual **chosen** technique, any rejected alternatives and available reason. A plan may show full recomputation, incremental techniques such as ROW_BASED, or NO_OP. If no event is visible, record unknown. A short run or unchanged output cannot establish the strategy. Confirm the planned flow succeeded. [MV strategy and eligibility](https://docs.databricks.com/aws/en/ldp/incremental-refresh)
5. Separate status from release. Require success of the whole intended graph, reconciled counts, signed totals, freshness and Finance exception review. A successful provisional report is still provisional.

For a closer look at named metrics run this **Python cell in 02_checks**. Replace the update ID. Empty results can mean no metric-bearing event for that update.

```python
update = "paste-update-id"
display(spark.sql(f"""
 WITH quality AS (
   SELECT timestamp,origin.flow_name AS flow,
    explode(from_json(get_json_object(details,'$.flow_progress.data_quality.expectations'),
      'array<struct<name:string,dataset:string,passed_records:bigint,failed_records:bigint>>')) AS e
   FROM event_log(TABLE({DB}.landed_order_events))
   WHERE event_type='flow_progress' AND origin.update_id=:uid)
 SELECT timestamp,flow,e.* FROM quality ORDER BY timestamp,flow,e.name""",args={"uid":update}))
```

### Update worksheet

| Stage / update ID | Source deltas W/P/M | Rule observations | Canonical plan | Gold plan | Control result | Release decision |
|---|---|---|---|---|---|---|
| 2 / … | 1 / 1 / 2 expected | … | … | … | … | … |
| 3 / … | 0 / 0 / 0 expected | … | … | … | … | … |
| 4 / … | 0 / 0 / 0 expected | … | … | … | … | … |

## Recovery drills

| Symptom | Investigate first | Recovery and proof |
|---|---|---|
| Input table cannot be resolved | Catalog, default schema, run-as grants, 01 success | Correct namespace and validate the graph |
| Unexpected extra delivery | delivery_id across the three inputs, flow rename, checkpoint reset | Isolate replay range and reconcile identities before publication |
| No output for a refund | Reasons, identity_map, pending, link status, hold | Correct producer or reference data through its owner, then recheck the same delivery |
| Duplicate region | Count region_map rows per location | Run 9fix and normal update, check old and new IDs |
| Gold total unchanged after dimension edit | Region keys, MV dependencies, flow completion | Compare individual buckets, inspect the planning event |
| Notebook loses variables | Session restarted | Run all of 02 again, then inspect current stage |
| Free compute exhausted | Workspace quota notice | Resume after reset, inspect inputs before retrying delivery |

**Optional rebuild drill after 10 only.** In a disposable schema, verify that all 16 original input rows remain and 9fix has run. Save current controls and payload IDs. Choose full refresh of the entire graph only if these inputs and reference tables are complete and you want to rebuild the disposable outputs. Run `inspect_batch("10")` again. Expect identical business IDs and totals. Processing timestamps may differ. A normal update preserves streaming progress. A full refresh resets state and can permanently lose data that has expired from the source. Resetting a checkpoint while retaining target rows can duplicate deliveries. Keep a recovery copy and a reviewed replay plan in production. [Update and refresh semantics](https://docs.databricks.com/aws/en/ldp/updates)

**Physical schema change drill.** In a separate disposable rehearsal compare the original POS schema with a proposed replacement where cents is a decimal dollar field. At the adapter boundary test 5000 cents → 50.00 and 50.00 dollars → 50.00 independently. Require an explicit version and dual-read transition, preserve raw records, reconcile overlap by source event and compare day totals before retiring the old flow. A rename without unit metadata can leave every field parseable while understating sales by 100×. Do not change the live exercise input schema mid-run.

## Optional AUTO CDC · effective time versus current time

Treat this as a **counterfactual**. In Batch 3 the store had always belonged to Central. Here management asks what the report would show if the store actually moved on January 15. Keep the existing current mapping. The separate region_changes feed starts with three January 1 assignments. Each key has at most one change per effective day. A real feed with intra-day changes needs a finer business sequence and compatible event timestamps.

1. After 10 add [extensions/history.py](../extensions/history.py) alongside the five core sources. The new flow reads an append-only dimension change feed. AUTO CDC maintains a Type 2 target with validity boundaries. Type 1 would overwrite the earlier assignment. See [the AUTO CDC API](https://docs.databricks.com/aws/en/ldp/developer/ldp-python-ref-apply-changes).
2. In 02 run `deliver("history")`, trigger an ordinary update, then `inspect_batch("history")`. This control covers the unchanged **current** report.
3. Run the following **02_checks Python** cell for the extra history assertion.

```python
display(spark.table(f"{DB}.region_history").orderBy("location_id","__START_AT"))
rows = spark.table(f"{DB}.sales_as_of").collect()
wanted = {(date(2026,1,d),r):Decimal(v) for (d,r),v in B10.items() if r!="Central"}
wanted[(date(2026,1,10),"West")] = Decimal(150)
diff = compare(wanted,[(r.business_day,r.region,r.net_sales) for r in rows])
print(diff)
assert all(x[-1]=="PASS" for x in diff)
```

Find two S rows, West on [Jan 1, Jan 15) and Central from Jan 15. The half-open interval prevents double matching at the boundary. Both perspectives total $370. January 10 West becomes $150 in the as-of report. A separately published snapshot remains necessary to reproduce what was actually released before a retroactive correction.

**Close exercise.** Assume January is locked on February 5 and D013 arrives February 10. Restated January falls by $10. A frozen close preserves the previous amount. If the Controller instead authorizes a February adjustment, record the −$10 entry with original sale, adjustment ID and approval. Avoid counting it in both a restated January and a consolidated February adjustment. Label report versions explicitly.

## Optional Kafka adapter

The website publishes completed payment events to web-payments. Use UTF-8 order ID as key to group related events on a partition under a consistent partitioner. Do not infer global ordering. The producer reuses an event ID and revision on retries and increments the revision for corrections. The broker's topic, partition and offset distinguish physical records within a cluster/topic lifetime. The JSON value carries business time. Broker timestamp is transport metadata.

**Producer example, key ORD-001, JSON value**

```json
{"event":"WEB-101","orderNo":"ORD-001","day":"2026-01-10","site":"W","kind":"SALE","amount":"80.00","currency":"USD","version":1}
```

**Producer example, key ORD-003, JSON value**

```json
{"event":"WEB-102","orderNo":"ORD-003","day":"2026-01-10","site":"M","kind":"SALE","amount":"100","currency":"USD","version":1}
```

See [the replacement Python snippet](../extensions/kafka_adapter.txt). Only the website reader and transport envelope change. web_adapter, quality, resolution, refund checks and Gold stay in place. The fixture manifest and D-number assertions are specific to Delta. Supply a separate offset manifest and compare business results in the Kafka rehearsal. Start with a fresh target and reviewed offsets. Do not reuse the Delta checkpoint or ingest both feeds blindly. A producer retry can create a new offset. Starting offsets govern new readers, while resumed reads rely on checkpoint progress.

No hosted broker is assumed. [Free Edition limits](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations) restrict outbound domains and active pipelines. Confirm approved networking, broker listeners, TLS, authentication, authorization and retention in a suitable environment before connecting. [Databricks Kafka connector](https://docs.databricks.com/aws/en/connect/streaming/kafka)

## Production considerations

- **Scale.** Estimate distinct source revisions, maximum refunds per sale and skew by marketplace. Inspect scan bytes, shuffles, update duration and changed partitions. Benchmark late corrections against a rebuild. Use a durable keyed event ledger and targeted recomputation of affected sales if global ranking becomes expensive. Never set a watermark solely to reduce cost without agreeing what happens after it expires.
- **Release.** Keep separate catalogs or schemas and pipeline identities for development, test and production. Version adapter contracts and rule sets. Run the local rehearsal, then an isolated Databricks integration run including failure recovery. Record code version and update ID. Require approval of historical deltas before promotion.
- **Alerts.** Page platform on pipeline failure or missing manifest. Send invalid payloads to producers and aged pending refunds to Payments Operations. Escalate over-refunds and source disagreements to Finance. Agree on thresholds per channel. One missing $100,000 payment can matter more than a high count of low-value errors.
- **Access.** Limit raw payloads and quarantine to authorized investigators. Publish aggregate views to Finance through an approved release snapshot or pointer. The independent notebook does not itself prevent consumers reading in-progress tables.
- **Evidence.** Store control results, settlement extracts, exception dispositions and sign-off per release. Reconcile source completeness independently of the crosswalk and the pipeline. A missing entire batch can produce a perfectly green DAG.
