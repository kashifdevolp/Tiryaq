# Architecture

## The problem

When a source sends wrong data, every table built from it becomes wrong too. Rebuilding everything costs more as history grows. Patching by hand is fast and leaves nobody sure that the numbers are right.

Tiryaq repairs only the rows the bad data reached, under approval, and then checks the result against a full rebuild.

## Data flow

```mermaid
flowchart LR
  F[Files] --> B
  K[Kafka] --> B
  B[(Bronze<br/>raw events)] --> S[(Silver<br/>clean sales)]
  S --> DS[(Gold<br/>daily by store)]
  DS --> DC[(Gold<br/>daily by city)]
  S --> MC[(Gold<br/>monthly by category)]
  S --> Q{Quality rules}
  Q --> I[Incident and quarantine]
  I --> A[Prepare and approve]
  A --> H[Heal]
  H --> S
  H --> P[Prove]
```

## Packages

| Package | Responsibility |
|---|---|
| `storage` | Table schemas, physical access, and the fenced lease |
| `pipeline` | Ingestion, transforms, planning, crash-safe execution, proof |
| `quality` | Detection rules and learned price ranges |
| `incidents` | Detection, quarantine, approval, dismissal, healing |
| `platforms` | Local Spark session, and the Databricks job |
| `app` | FastAPI service, sign-in, read models, live feed |
| `synthetic` | Generated sales with a known right answer, demo, benchmark |

`storage` and `pipeline` know nothing about incidents. `incidents` knows nothing about the web app.

## Decisions

### 1. Lineage is declared, not stored
Every derived table states how a parent row maps to its key (`pipeline/model.py`). That one function builds the table, traces bad rows forward and limits the recompute. Storing an edge per row would be larger than the data.

**Cost:** it works for tables whose rows can be recomputed per key. A wrong declaration would heal the wrong rows, which is why the proof step exists.

### 2. Recompute, never patch
A heal rebuilds the affected keys from their parents. It does not add or subtract differences, so running it twice is harmless.

**Cost:** one bad sale forces its whole store-day and category-month to be read again.

### 3. Keys are logged before anything is written
If a repair moves a sale from Monday to Tuesday, both days need fixing. Once Silver is healed, nothing in it remembers Monday. The affected keys are made durable first, and one appended `STARTED` row commits both the keys and the decisions. After a crash, the next writer finishes the run from that log.

### 4. A lease with fencing, not a lease alone
A paused process can wake after its lease has expired and keep writing. Each lease has an increasing epoch, and every write carries it as a Delta transaction version. A new holder first advances every table to its own epoch, then reads.

**Cost:** one writer at a time per pipeline, plus five small commits per lease.

### 5. Writes use `replaceWhere`, not `MERGE`
Delta accepts a transaction version either as a writer option or as a session setting. `MERGE` can only use the session setting, and Databricks serverless does not allow that setting. So a heal swaps the affected days with a fenced `replaceWhere` overwrite.

**Cost:** unchanged rows in those days are copied. Their `run_id` is kept, so the audit of who changed what stays exact.

### 6. Detection reads only what changed
Each run logs the store-days it touched. A check reads those days, and marks the run as checked only after its incidents are open. A crash therefore repeats a check instead of skipping it.

Prices are compared with each product's own recent range, from quartiles, with a limit against the list price behind it. Quartiles barely move when a minority of rows is wrong.

**Cost:** a genuine price change opens an incident. An approver can dismiss it with a reason, and the same rows do not reopen it.

### 7. Approval covers the Silver change, not Gold totals
Binding approval to Gold would void it each time an unrelated sale arrived. If the repair itself changes, the approval is void.

### 8. Tiryaq never invents a value
Corrected rows come from the source as a repair batch. They are stored in Bronze and ignored until an approved incident admits them. Duplicates need no new data, so they can be removed directly.

### 9. Two kinds of proof
`prove` compares live tables with a full rebuild. Both use the same transforms, so a transform bug would appear on both sides. For synthetic data, the generator also computes the answer in plain Python.

### 10. `sale_id` starts with its original date and never changes
All revisions of a sale sit in one Bronze partition, so a heal does not scan history.

**Cost:** sources must respect the format.

## Known limits

- Tables commit one at a time. During a heal, Gold can briefly disagree with Silver.
- `prove` costs a full rebuild. At scale, run it on a schedule or a sample.
- Finding new batches reads one column of all of Bronze.
- Anyone with direct write access to the tables can bypass the workflow. Restrict that with catalog permissions.
- The command line trusts the name given with `--as`. The web app and the Databricks notebook check who you are.
