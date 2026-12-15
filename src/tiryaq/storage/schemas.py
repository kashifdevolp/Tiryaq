"""Every table, declared once. Money is integer paisa, never floating point.

`k` is the canonical row key. `run_id` records which run last changed the row."""

RAW_FIELDS = """sale_id STRING, revision INT, store_id INT, terminal_id INT, receipt_no BIGINT,
  line_no INT, product_id INT, sale_ts STRING, qty INT, unit_price BIGINT,
  batch_id STRING, batch_type STRING"""
LANDING = RAW_FIELDS + ", malformed STRING"

_MEASURES = "sales BIGINT, qty BIGINT, amount BIGINT, run_id STRING"

# name -> (columns, partition column)
TABLES = {
    "bronze.sales_raw": (LANDING + ", origin_date STRING, ingested_at TIMESTAMP", "origin_date"),
    "silver.sales": (("k STRING, sale_date DATE, store_id INT, terminal_id INT, receipt_no BIGINT, line_no INT, "
                      "product_id INT, revision INT, qty BIGINT, unit_price BIGINT, amount BIGINT, "
                      "source_batch STRING, run_id STRING"), "sale_date"),
    "gold.daily_store": (f"k STRING, sale_date DATE, store_id INT, {_MEASURES}", None),
    "gold.daily_city": (f"k STRING, sale_date DATE, city STRING, {_MEASURES}", None),
    "gold.monthly_category": (f"k STRING, month DATE, category STRING, {_MEASURES}", None),
    "dim.store": ("store_id INT, city STRING", None),
    "dim.product": ("product_id INT, category STRING, list_price BIGINT", None),
    "dim.manifest": ("store_id INT, sale_date DATE, expected_lines BIGINT", None),
    # Who may write, and what each run did
    "control.lease": ("name STRING, holder STRING, epoch BIGINT, expires_at DOUBLE", None),
    "control.runs": (("run_id STRING, kind STRING, status STRING, epoch BIGINT, batches ARRAY<STRING>, "
                      "incident_id STRING, at TIMESTAMP"), None),
    "control.run_keys": ("run_id STRING, table_name STRING, k STRING", None),
    "control.decisions": ("run_id STRING, incident_id STRING, action STRING, sale_id STRING, batch_id STRING", None),
    # Quality checks
    "control.checked_runs": ("run_id STRING, at TIMESTAMP", None),
    "control.price_profile": ("product_id INT, low BIGINT, high BIGINT, samples BIGINT, as_of DATE", None),
    # Incidents
    "control.incidents": ("incident_id STRING, kind STRING, store_id INT, sale_date DATE, detail STRING", None),
    "control.incident_rows": ("incident_id STRING, sale_id STRING", None),
    "control.incident_events": (("incident_id STRING, event STRING, actor STRING, plan_hash STRING, "
                                 "note STRING, at TIMESTAMP"), None),
    "control.quarantine": ("incident_id STRING, table_name STRING, k STRING", None),
}
