# Operations

| Situation | What to do |
|---|---|
| A heal or load was interrupted | Run `load` or `heal` again. It finishes the interrupted run first |
| `refused: held by ...` | Another writer is active. Wait, or after confirming it is dead use `heal --takeover` |
| Incident says the source supplied 0 of N rows | Ask the source to resend them as a `repair` batch. The rows stay quarantined |
| The data was right | Dismiss the incident with a reason |
| `prove` reports a difference | Stop healing. Compare the named table with `pipeline.rebuild` before anything else |
| Approval refused as changed | The repair rows changed after approval. Prepare and approve again |

**Slack.** Create an incoming webhook and start the server with `TIRYAQ_SLACK_WEBHOOK=<url>` in the environment. Never commit it.

**Kafka.** `docker compose up -d`, then `tiryaq --data data/live publish --kafka localhost:9092` and `tiryaq --data data/live watch --kafka localhost:9092`.

**AWS.** `infra/` holds a budget alarm and an encrypted backup bucket. Run `terraform plan -var alert_email=<you>` and read it before applying.

**Crash drill.** `TIRYAQ_CRASH_AT=applied:silver.sales tiryaq ... heal ...` kills the process at that step. Then heal with `--takeover`.
