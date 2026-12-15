"""Slack alerts. Does nothing unless TIRYAQ_SLACK_WEBHOOK is set."""
import json
import os
import urllib.error
import urllib.request

from pyspark.sql import functions as F


def incidents_opened(lake, ids):
    url = os.environ.get("TIRYAQ_SLACK_WEBHOOK")
    if not ids or not url:
        return "not sent" if ids else "nothing to send"
    from . import incidents
    rows = lake.read("control.incidents").where(F.col("incident_id").isin(ids)).orderBy("incident_id").collect()
    lines = []
    for r in rows:
        hit = ", ".join(f"{t} {n}" for t, (n, _) in incidents.trace(lake, r.incident_id).items())
        lines.append(f"*{r.incident_id}* {r.kind}, store {r.store_id}, {r.sale_date}: {r.detail}. Affected rows: {hit}")
    body = json.dumps({"text": "Tiryaq quarantined bad data\n" + "\n".join(lines)}).encode()
    req = urllib.request.Request(url, body, {"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=10):
            return "sent"
    except urllib.error.URLError as e:
        return f"failed ({e.reason}), incidents are still open"     # never print the URL, it is a secret
