# Why did a six-row audit report 16 rows read?

In the region correction run, the store's mapping changed and no order arrived. The audit still ran a full recomputation. I opened the refresh statement in the pipeline's Performance tab to see what Spark had read.

These figures come from a Databricks run of the original single-file implementation on the synthetic fixtures. The repository splits those definitions by responsibility. Execution plans can change across runs. The counts below are observations from one run, not expected performance targets.

## Four scans, three uses of the same table

| Input and purpose | Rows examined by the scan | Rows emitted |
|---|---:|---:|
| All ranked deliveries for the final audit | 6 | 6 |
| Eligible candidates for financial checks | 6 | 4 |
| Eligible sales for the parent lookup | 6 | 3 |
| Known location IDs | 3 | 3 |
| **Total across operators** | **21** | **16** |

The statement reported 16 rows read. In this profile that matched the sum of scan outputs. The operators examined the same records more than once. Neither number measures new arrivals or distinct payments.

The [resolution query](../src/pipeline/event_resolution.py) references the candidates through several branches. A common table expression names a result without guaranteeing one physical scan. The candidate branch filtered out the retry and mirror. The sales branch also dropped the refund. The location scan needed the ID, while Gold separately needed the region name.

The sales and location joins each emitted four rows. A shuffle, sort and window computed cumulative refund requests. The final left join kept all six deliveries, including two without financial balances. Those were the retry and the mirror, both excluded before the window.

## Why the refresh label matters

| Dataset | Observed in Batch 3 |
|---|---|
| ranked_candidates | No change |
| checked_regions | Incremental |
| order_event_resolution_audit | Full recompute |
| canonical_order_events | Incremental |
| net_sales_by_day_region | Incremental |

The upstream recomputation did not force a downstream full refresh. The profile shows how Spark executed the query. It doesn't establish why the planner chose recomputation. Check the selected technique and rejection reasons in the relevant update's planning event before attributing it to cost or eligibility.

## Reproduce the investigation

1. Follow [Batches 1–3](../scenarios/README.md). Record the correction update ID and verify that the company total stayed at $200.
2. Select the audit view, open **Performance**, then open its refresh statement and query profile. Compare rows scanned, output rows, join matches and the final write.
3. Run `evidence("your-update-id")` in the verification notebook. Compare the planner's choices with the [operations guide](../docs/operations.md). Record missing details as unknown.
4. Before changing the query, compare bytes read, shuffle, spill and duration on representative data. An extra persisted view can reduce repeated scans while adding writes and refresh overhead. These small fixtures cannot establish a speedup.

[Databricks pipeline query history](https://docs.databricks.com/aws/en/ldp/query-history) · [How to interpret refresh planning](https://docs.databricks.com/aws/en/ldp/incremental-refresh)
