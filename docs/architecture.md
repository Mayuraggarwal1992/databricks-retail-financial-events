# Why the pipeline splits after field validation

[Requirements and keys](requirements.md) · [Editable diagrams](diagrams/retail-flow.drawio) · [Observed execution](../performance/README.md)

The first design I considered was to enrich each payment as it arrived and sum the results. Two scenarios changed that design. A store's region can be corrected after a report goes out. A refund can arrive before the payment that tells us what it is worth and where it belongs.

![Stream processing and reevaluation in the region and late sale scenarios](diagrams/design-decisions.png)

## 1. Keep the delivery intact · R01, R02

[Ingestion](../src/pipeline/ingestion.py) uses three named append flows into `landed_order_events`. Each flow reads a different Delta source. Website JSON stays intact. POS sends integer cents and a compact trading date. Marketplace exports carry revision and parent sale fields. For typed sources the adapter reconstructs a JSON payload from the columns it received.

I keep the original amount text alongside its decimal value. A failed cast and a missing field both yield null, but the producer needs to know which defect to fix. I also keep the delivery ID. D005 is new input even though its producer already sent POS-101. A streaming checkpoint should let that delivery through.

A single union could produce the same schema. Independent flow names make it easier to see which channel contributed new rows. Preserve those names when reorganizing files and test replay before changing a flow's identity.

## 2. Decide what can be known at arrival · R03

[Field validation](../src/pipeline/data_quality.py) evaluates eleven named rules. The predicate for a missing sale reference checks whether the refund supplies an ID. Only the later join can establish whether the sale exists. A missing sale location is allowed on a refund because the sale supplies it.

The classifier retains rows and reports expectation metrics. Explicit filters route each delivery to exactly one of clean or quarantine. A failed amount rule leaves the message available to the producer. The separate `demo_drop` table measures what a drop policy would exclude. Nothing downstream reads it.

## 3. Guard the reference joins · R02, R10

[Reference validation](../src/pipeline/reference_data.py) checks one mapping per source event and one owner across copies of a business event. The crosswalk is seeded independently of the transactions. It can know the ID of SALE-004 before its payment arrives.

A $50 sale joined to two region rows contributes $100. Both rows could pass a field-level check. Grouping by location exposes the count to a failing expectation. An absent key produces no group at all, so the audit separately preserves unmapped sales as pending. The region check protects cardinality. The join in Gold enables historical restatement.

## 4. Resolve identity before summing money · R02, R08

[Ranking](../src/pipeline/event_resolution.py) first checks whether a source reused the same event revision with conflicting payloads. For equivalent retries, the smallest fixed-width delivery ID wins. The highest valid revision for that source event survives. A malformed newer revision leaves the previous valid version eligible.

Only then do current copies compete by business event ID. The owner's copy wins. A stable fallback can be provisional. Comparing minimum and maximum amounts exposes a disagreement even after one copy loses. Keep the losing delivery and its winner in the audit so that the $150 excluded in Batch 2 can be explained.

## 5. Reconsider relationships at refresh · R06, R07, R09

A stream-static lookup works when the value at processing time should stand. A later change on the static side alone will not revisit existing stream rows. That would leave D008 unresolved without a replay or explicit correction path. [Databricks stream-static joins](https://docs.databricks.com/aws/en/ldp/transform)

The [resolution view](../src/pipeline/event_resolution.py) uses a left join. A sale matches itself. A refund looks up its original sale. No match gives D008 a visible pending decision. Once D009 arrives, the join can match that same stored refund, validate its order and date, and inherit the sale location. The MV can reread old records during a refresh. No second delivery of D008 is needed.

An ordered window sums linked requests per original sale. A $30 refund followed by $80 against $100 puts the full second request on hold. The running total includes held requests, so later requests stay frozen. A policy that skips over a bad request would require a different allocation rule.

The final join restores retries and mirrors to the audit. The pending view shrinks when a relationship resolves. The quarantine status view keeps the original ticket and looks for an accepted higher revision. All three describe the latest decision. A separate versioned history would be needed to investigate every past transition.

## 6. Give Finance a stable interface · R04, R05

[Canonical events](../src/pipeline/financial_reporting.py) select only accepted decisions, sign each refund once and keep the original sale location. A customer can receive multiple refunds, so grouping by order at this point would lose distinct movements. The regional report joins the current location mapping and sums by each event's business date.

A real move between regions would call for an [effective-dated join](../extensions/history.py). Reproducing a previously approved report requires a snapshot. The [scenario guide](../scenarios/README.md) includes a before-and-after comparison.

## Checks outside the pipeline

The [verification notebook](../notebooks/02_checks.py) compares delivery IDs, decisions, reasons, signed amounts and individual report keys against fixture expectations. A successful update alone cannot authorize a release. In production I would also compare against processor settlement and expected exports. A missing store file could leave every ingested row perfectly valid.
