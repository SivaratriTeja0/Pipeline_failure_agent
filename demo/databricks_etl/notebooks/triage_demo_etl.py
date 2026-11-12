# Databricks notebook source
# Triage agent demo notebook: one notebook, four steps, chosen by the "step" parameter from the Airflow DAG
# triage_dbx_etl. Small generated data in the schema triage_demo of the current catalog.
#
# Every write overwrites only the rows of the run's own date (replaceWhere), so running a step again gives the same
# final state.
#
# DELIBERATE DEMO FAULT: the load step raises a connection reset on try 1, before it writes anything. When the
# task is cleared in Airflow it runs again with try 2 and succeeds.

# COMMAND ----------

dbutils.widgets.text("step", "")
dbutils.widgets.text("run_date", "")
dbutils.widgets.text("try_number", "1")

STEP = dbutils.widgets.get("step")
RUN_DATE = dbutils.widgets.get("run_date")
TRY_NUMBER = dbutils.widgets.get("try_number")
SCHEMA = "triage_demo"

if STEP not in ("extract", "transform", "load", "publish") or not RUN_DATE:
    raise ValueError(f"unknown step {STEP!r} or missing run_date {RUN_DATE!r}")
print(f"[demo] step={STEP} run_date={RUN_DATE} try_number={TRY_NUMBER}")

# COMMAND ----------

from pyspark.sql import functions as F

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {SCHEMA}")
ONLY_THIS_DATE = f"run_date = '{RUN_DATE}'"


def overwrite_this_date(df, table):
    """Replace only this run's date in a Delta table: the same input always gives the same final rows."""
    (df.write.format("delta").mode("overwrite").option("replaceWhere", ONLY_THIS_DATE)
     .saveAsTable(f"{SCHEMA}.{table}"))
    print(f"[demo] wrote {df.count()} row(s) for {RUN_DATE} to {SCHEMA}.{table}")


# COMMAND ----------

if STEP == "extract":
    rows = [(f"o-{RUN_DATE}-{i}", f"c-{i % 4}", ["north", "south", "east", "west"][i % 4], 10.0 * (i + 1))
            for i in range(12)]
    bronze = (spark.createDataFrame(rows, "order_id string, customer_id string, region string, amount double")
              .withColumn("run_date", F.lit(RUN_DATE)))
    overwrite_this_date(bronze, "orders_bronze")

elif STEP == "transform":
    silver = (spark.table(f"{SCHEMA}.orders_bronze").where(ONLY_THIS_DATE)
              .where(F.col("amount") > 0).dropDuplicates(["order_id"]))
    overwrite_this_date(silver, "orders_silver")

elif STEP == "load":
    if TRY_NUMBER == "1":
        # Deliberate demo fault, before any write: nothing in gold has changed.
        raise ConnectionResetError("server closed the connection unexpectedly: Connection reset by peer "
                                   "while reading orders_silver")
    gold = (spark.table(f"{SCHEMA}.orders_silver").where(ONLY_THIS_DATE)
            .groupBy("run_date", "region").agg(F.count("*").alias("orders"), F.sum("amount").alias("revenue")))
    overwrite_this_date(gold, "orders_gold_by_region")

elif STEP == "publish":
    summary = (spark.table(f"{SCHEMA}.orders_gold_by_region").where(ONLY_THIS_DATE)
               .groupBy("run_date").agg(F.sum("orders").alias("orders"), F.sum("revenue").alias("revenue")))
    overwrite_this_date(summary, "daily_summary")
