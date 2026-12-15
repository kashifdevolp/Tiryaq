# Running on Databricks

Built for serverless compute, so it fits Databricks Free Edition. **It has not yet been run on a real workspace.** The bundle files pass the official CLI schema. Start with the demo job, which fails loudly if anything is wrong.

## First run

```bash
brew install databricks/tap/databricks
databricks auth login --host https://<your-workspace>

source .venv/bin/activate
databricks bundle validate
databricks bundle deploy
databricks bundle run tiryaq_demo
```

The demo creates its own schemas (`tiryaq_demo_bronze` and so on), runs the story from bad data to proof, and fails the job unless the result is proven. Each run drops and rebuilds those demo schemas only.

## The real pipeline

```bash
databricks bundle run tiryaq_sample_data    # once, if you have no data of your own
databricks bundle run tiryaq_pipeline       # setup, fence check, load, detect
```

Your own files go to the volume `workspace.tiryaq_control.files`, under `landing/`.

The `fence_check` task proves on your compute that a writer which lost its lease cannot write. If it fails, nothing after it runs.

Open `notebooks/review.py` from the deployed bundle to prepare, approve, dismiss and heal. It records your own Databricks account. The preparer cannot approve, so a real review needs two accounts.

`tiryaq_prove` compacts the tables and repeats the proof every night. Both schedules are paused until you enable them.

## Other settings

| Need | How |
|---|---|
| Another catalog | `--var catalog=<name>` |
| Other schema names | `--var prefix=<name>_` |
| Remove the jobs | `databricks bundle destroy`. The tables stay |
