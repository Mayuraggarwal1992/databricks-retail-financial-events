# Retail financial events on Databricks

> “How much did we sell each day, by region, after refunds?”

I built this project to work through a design question hidden in that request. **When another system sends new information, which numbers should change?**

In one scenario a $20 refund arrives before its $60 sale. The next update ingests one message, accepts two financial events and adds $40 to net sales. In another, no orders arrive at all, yet $50 moves between regions. Both are correct under the reporting policy.

The project runs on one triggered, serverless Lakeflow Spark Declarative Pipeline (SDP). Three Delta tables simulate website events, store receipts and marketplace exports. All data is synthetic. The notebooks generate it locally in Databricks.

## From the first conversation to a design

I used a short, fictional requirements discussion to make the assumptions explicit.

**Finance analyst** — “The website and marketplace both show the same order. Can we keep one record per order?”

**Architect** — “What if the customer returns part of it tomorrow?”

**Analyst** — “Keep both money movements. The marketplace owns the original payment. The refund belongs to the day we issued it.”

That answer sets the grain. One order can have several financial events. Several systems can describe the same event. A retry can even deliver the same source message twice.

| Follow-up question | Policy in this project | Design consequence |
|---|---|---|
| Is a missing amount the same problem as a missing sale? | The producer must fix the amount. A sale might just be late. | Quarantine one, keep the other pending. |
| Who owns a marketplace sale? | Prefer the marketplace. Flag a temporary website value while waiting. | Rank by business identity and source ownership. |
| Was the store reassigned or was its region wrong all along? | The original assignment was wrong. Restate management reporting. | Keep the location ID and join the current region in Gold. |

[Full requirements, keys and acceptance tests](docs/requirements.md)

## Architecture

```mermaid
flowchart LR
  S["Web · POS · Marketplace"] --> L["Normalize each delivery"]
  L --> Q{"Fields valid?"}
  Q -->|No| X["Quarantine"]
  Q -->|Yes| R["Resolve identity and refunds"]
  M["Owners and locations"] --> R
  R -->|Waiting| P["Pending"]
  R -->|Accepted| C["Signed events"]
  C --> G["Daily net sales"]
  M --> G
```

The streaming tables preserve what arrived and apply eleven field checks. The materialized views (MVs) answer a different question. Given the sales, refunds and mappings available now, what should Finance recognize?

A stream-static lookup would use the available sale when the refund arrived. A later change to the static side alone would leave that old result untouched. Here the MV can match the stored refund when the missing sale appears. See [the design decisions](docs/architecture.md) and the [editable diagram](docs/diagrams/retail-flow.drawio).

<details>
<summary>Follow all nine deliveries through Batch 5B</summary>

![Detailed Lakeflow dataset graph and the Batch 5B reconciliation](docs/diagrams/retail-flow.png)

</details>

### Where the logic lives

| Pipeline source | Responsibility |
|---|---|
| [ingestion.py](src/pipeline/ingestion.py) | Three named append flows convert JSON, cents and export fields to a shared event schema. |
| [data_quality.py](src/pipeline/data_quality.py) | The same predicates produce expectation metrics and rejection reasons. |
| [reference_data.py](src/pipeline/reference_data.py) | Check ownership and mapping cardinality before joining to money. |
| [event_resolution.py](src/pipeline/event_resolution.py) | Rank copies, link refunds to sales, calculate running requests and explain each decision. |
| [financial_reporting.py](src/pipeline/financial_reporting.py) | Apply the sign once per accepted event and sum by day and current region. |

## Run the first two batches

1. Put the two [source notebooks](notebooks/) in one Databricks Workspace folder as Python notebooks named `01_console` and `02_checks`. Use a fresh schema. The default is `workspace.retail_financial_events`. If needed, change the catalog widget default and schema suffix in `01_console` before running.
2. Run all of `02_checks` on serverless notebook compute. Its first executable cell runs `01_console`, which creates the source tables and seeds the mappings. Neither notebook starts the pipeline.
3. Create one triggered, serverless ETL pipeline. Set its default catalog and schema to the values printed by the notebook. Add **all five Python files in [src/pipeline](src/pipeline/)** as transformation sources. Keep notebooks, tests and extensions outside the source list. Remove any generated sample transformations. [Databricks source file setup](https://docs.databricks.com/aws/en/ldp/multi-file-editor)
4. In a fresh cell of `02_checks`, run `deliver("1")`. Start a normal pipeline update in the UI. After it completes, run `inspect_batch("1")`. Expect three sales totaling $230.
5. Run `deliver("2")`, start another normal update and run `inspect_batch("2")`. Seven deliveries now explain four accepted events, one retry, one mirror and one malformed refund. Net sales are $200. Run `evidence()` to inspect the refresh.

Use one writer. The driver merges each source separately by delivery ID. Repeat a delivery command safely if interrupted, then check all inputs before updating. Earlier stages do not rewind the data. Start a fresh run with a separate target schema and pipeline.

[All ten scenarios and expected results](scenarios/README.md) · [Monitoring, failure recovery and optional AUTO CDC](docs/operations.md)

## What I learned

- **Valid fields can still produce the wrong total.** Summing the six clean deliveries in Batch 2 would report $350. Explaining the $150 difference required two distinct identity rules.
- **A correct total can hide an incorrect report.** Checking only the company total misses the entire Batch 3 region correction.
- **The pipeline graph and the query profile answer different questions.** One audit refresh produced six decisions from four scans. [How I traced 21 rows examined to 16 scan outputs and six decisions](performance/README.md).

## Check the SQL locally

From the project root, use Python 3.11 or newer in a virtual environment.

```bash
python -m pip install -r requirements-dev.txt
python tests/rehearse.py
```

The [local test](tests/rehearse.py) reads the fixture definitions and MV queries, adapts a few Spark expressions to DuckDB and compares each result with hand-written expectations. It simulates the duplicate mapping check and supplies example history intervals. Use Databricks to verify streaming progress, expectation enforcement, AUTO CDC and refresh choices.

This is a reproducible case study. The order crosswalk and settlement expectations are fixtures. Production deployment would need independent source controls, access policies and a release process for approved reports. See [production considerations](docs/operations.md#production-considerations).
