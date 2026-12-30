# What Finance means by daily net sales

[Project overview](../README.md) · [Architecture decisions](architecture.md) · [Scenario guide](../scenarios/README.md)

The reporting team wants one row for each business day and region with activity. Count completed USD payments, subtract completed refunds and keep the two on their respective business dates. A refund inherits the original payment’s location. The current management hierarchy determines the region.

The retailer and roles below are fictional. The owners indicate who would need to approve each policy in a real rollout.

## What the analyst clarified

**“What counts as a duplicate?”** A store may retry a message when an acknowledgement goes missing. The marketplace and website also publish their own descriptions of a single payment. A third record for that order may be a legitimate partial refund. Amount and order number alone cannot distinguish these cases.

**“What do we do when a refund arrives first?”** Keep the refund visible to Operations and out of the reported total. Reassess it when the sale arrives. If the producer omitted the amount, only a correction from the producer can supply it.

**“Can last week’s report change?”** Yes, for this management report. The January 10 store sale should move to Central when the location steward corrects a mistake. A store that actually moved later would need effective dates. A signed-off accounting close would need a separate release policy.

## Identity and grain

| Identifier | What it identifies | Example |
|---|---|---|
| `delivery_id` | One physical delivery across all inputs | D002 and D005 each arrived once. |
| `src, source_event_id, revision` | A particular version of a producer event | Both deliveries contain POS-101 revision 1. |
| `business_event_id` | One payment or refund across systems | WEB-102 and MKT-101 both describe SALE-003. |
| `order_id` | The customer's order | ORD-003 has both SALE-003 and REF-001. |
| `original_sale_id` | The payment a refund applies to | REF-003 points to SALE-004. |
| `location_id` | The site that owns the payment | S stays fixed when its region changes. |
| `business_day, region` | The report row | January 10 West changes from $150 to $100. |

Amounts arrive as positive magnitudes with at most two fractional digits. The adapters accept three source contracts, including POS cents. Normalized amounts use DECIMAL(18,2). The producer supplies the business date. Arrival timestamps measure operational delay. The project excludes currency conversion, chargebacks, tax allocation and settlement fees.

## Requirements and acceptance criteria

Each scenario number refers to a delivery in the [runbook](../scenarios/README.md). The [notebook controls](../notebooks/02_checks.py) specify expected results independently of the transformations.

| ID | Business rule and owner | Implementation | Scenario and evidence |
|---|---|---|---|
| R01 | Integration must tolerate repeating a delivery command. | [Insert-only merge](../notebooks/01_console.py) | 1 twice still yields three deliveries. |
| R02 | The order service distinguishes retries from mirrors. | [Ranking](../src/pipeline/event_resolution.py) | 2 keeps D002 over D005 and D003 over D004. |
| R03 | Producers must correct malformed money fields. | [Quality split](../src/pipeline/data_quality.py) | 2 retains D007. In 10, D016 has three reasons on one delivery. |
| R04 | The location steward corrects prior regional attribution. | [Current mapping join](../src/pipeline/financial_reporting.py) | 3 moves $50 and leaves the total at $200. |
| R05 | Reporting must detect a bad daily amount even on an idle day. | [Reconciliation](../notebooks/02_checks.py) | 4 first passes, then detects a deliberate $10 discrepancy. |
| R06 | Operations waits for an absent sale and rechecks it automatically. | [Sale lookup](../src/pipeline/event_resolution.py) | 5a holds D008 pending. In 5b one new sale adds two accepted events. |
| R07 | Finance Risk holds requests once cumulative refunds exceed the payment. | [Refund window](../src/pipeline/event_resolution.py) | 6 holds D010 in full. $110 requested against $100. |
| R08 | Finance permits provisional sales until the designated source reports. | [Owner ranking](../src/pipeline/event_resolution.py) | 7a–7b replaces $120 with $115 and flags the conflict. |
| R09 | Operations must retain the bad delivery when its correction arrives. | [Correction status](../src/pipeline/event_resolution.py) | 8 resolves D007 through D013. Quarantine retains D007. |
| R10 | A location must never multiply a payment. The steward repairs ambiguity. | [Grouped expectation](../src/pipeline/reference_data.py) | 9 fails on duplicate S. 9fix restores $345. |

## What still needs a business decision before rollout?

- How long can a missing sale remain pending? Who reviews the monetary exposure before closing a period?
- Are marketplace and website amounts comparable after fees? Which discrepancies prevent publication?
- Which settlement sequence orders same-day partial refunds? The sample uses a deterministic event ID tie-breaker.
- Which publication must survive a later correction? The current resolution view alone cannot reproduce every earlier decision.
