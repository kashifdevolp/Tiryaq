# Tiryaq

**Self-healing data pipeline. It finds bad data, repairs only the rows it touched, and proves the result.**

PySpark · Delta Lake · Structured Streaming · Kafka · Databricks · FastAPI · React

![Live dashboard](docs/img/live.png)

## The problem

One store sends a Rs 7,475 sale as Rs 747,513. The daily, city and monthly reports are now all wrong. The usual choices are to rebuild everything, which gets slower as history grows, or to patch by hand, which nobody can fully trust.

## The solution

1. **Detect** wrong values, duplicates sent under new IDs, and missing sales, reading only the days that changed.
2. **Quarantine** the affected rows in every table. Everything else stays in use.
3. **Prepare and approve.** The person who prepares a fix cannot approve it. If the data was right, an approver dismisses the incident with a reason.
4. **Heal** by recomputing only the affected keys from their parents.
5. **Prove** by comparing every table with a full rebuild.

A heal that is interrupted is finished by the next run. A stalled writer that wakes up late cannot overwrite newer work.

![Incident page](docs/img/incident.png)

## Architecture

```mermaid
flowchart LR
  F[Files] --> B
  K[Kafka] --> B
  B[(Bronze)] --> S[(Silver)] --> G[(Gold)]
  S --> Q{Quality rules} --> I[Quarantine] --> A[Approve] --> H[Heal] --> S
  H --> P[Prove]
```

| Layer | Technology | Why |
|---|---|---|
| Processing | PySpark | The same code runs on a laptop and on a cluster |
| Storage | Delta Lake | Atomic commits and transaction versions, which the repair and fencing depend on |
| Ingestion | Structured Streaming, Kafka | Checkpoints, so a restart neither loses nor repeats data |
| Platform | Databricks bundle | Jobs, schedules and environment as code |
| Backend | FastAPI | Roles, background jobs and an audit trail |
| Frontend | React, TypeScript | Live pipeline, incidents and lineage |
| Delivery | GitHub Actions, Terraform | Checks on every push, AWS guardrails as code |

[Architecture and decisions](docs/ARCHITECTURE.md) · [Databricks](docs/DATABRICKS.md) · [Operations](docs/OPERATIONS.md)

## Run it

Needs Python 3.12 and Node 24. Java comes with the install.

```bash
make install web
make demo                                   # the whole story in the terminal

source .venv/bin/activate
tiryaq user add yourname --role admin
tiryaq --data data/live seed --repairs
tiryaq --data data/live ingest
tiryaq --data data/live detect
make serve                                  # http://127.0.0.1:8000
```

`make serve` runs simulated shops through the real pipeline. A fix needs two people, so also create an `engineer` and an `approver`.

On Databricks: `databricks bundle deploy && databricks bundle run tiryaq_demo`.

## Layout

```
src/tiryaq/
  storage/      schemas, table access, fenced lease
  pipeline/     ingest, transforms, plan, crash-safe execution, proof
  quality/      detection rules, learned price ranges
  incidents/    detection, quarantine, approval, healing
  platforms/    local Spark, Databricks job
  app/          API, sign-in, live feed
  synthetic/    sample data with a known answer, demo, benchmark
frontend/       React dashboard
resources/      Databricks jobs
notebooks/      incident review on Databricks
infra/          Terraform for AWS
tests/          unit and integration
```

## Status

| Check | Result |
|---|---|
| Version 1.0 engine after its restructure | **Not yet run end to end.** The tests run in GitHub Actions on every push |
| Earlier version: 24,000 sales with three faults | Healed, 0 differences from a full rebuild and from an answer computed without Spark |
| Earlier version: heal killed midway, then resumed | 0 differences |
| Earlier version: Kafka 3.9 consumer killed midway | All 24,043 rows arrived once |
| Databricks bundle files | Pass the official CLI schema. **Never run on a real workspace** |
| Terraform | Validates. **Never applied** |
| Large data | **Not measured.** Use `tiryaq bench` |

## Limits

- All data here is synthetic.
- One writer at a time per pipeline.
- The web app uses local accounts. Put company sign-on and HTTPS in front of it before real use.
