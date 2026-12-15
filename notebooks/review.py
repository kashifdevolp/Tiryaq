# Databricks notebook source
# MAGIC %md
# MAGIC # Review incidents
# MAGIC Prepare, approve, dismiss and heal. Every step is recorded under your own Databricks account, and the
# MAGIC person who prepared a fix cannot approve it. Choose the values at the top, then run the cells you need.

# COMMAND ----------

import sys

sys.path.append("../src")

from tiryaq import incidents
from tiryaq.storage import Lake
from tiryaq.synthetic import story

dbutils.widgets.text("catalog", "workspace")  # noqa: F821
dbutils.widgets.text("prefix", "tiryaq_")  # noqa: F821
dbutils.widgets.text("incident", "")  # noqa: F821
dbutils.widgets.text("reason", "", "Reason (dismiss only)")  # noqa: F821
dbutils.widgets.dropdown("step", "list", ["list", "prepare", "approve", "dismiss", "heal"])  # noqa: F821

get = dbutils.widgets.get  # noqa: F821
lake = Lake(spark, catalog=get("catalog"), prefix=get("prefix"))  # noqa: F821
me = spark.sql("SELECT current_user()").first()[0]  # noqa: F821

# COMMAND ----------

iid, step = get("incident"), get("step")
if step == "prepare":
    story.print_preview(lake, iid, me)
elif step == "approve":
    print("approved plan", incidents.approve(lake, iid, me))
elif step == "dismiss":
    incidents.dismiss(lake, iid, me, get("reason"))
elif step == "heal":
    print("healed by", incidents.heal(lake, iid, me)[0])
story.print_incidents(lake)

# COMMAND ----------

# MAGIC %md Rows you can trust today, and rows you cannot:

# COMMAND ----------

display(incidents.serving(lake, "gold.daily_city").orderBy("sale_date", "city"))  # noqa: F821
