# Databricks notebook source
# Triage agent demo notebook for the Databricks Jobs adapter (Phase 3): one notebook, five steps, chosen by the
# "step" parameter of the job triage_dbx_job. Small generated data in the schema triage_demo of the current catalog.
#
# Every write overwrites only the rows of the run's own date (replaceWhere), so running a step again gives the same
# final state.
#
# DELIBERATE DEMO FAULT: the load_gold step raises a connection reset while the job run has never been repaired
# ({{job.repair_count}} is 0), before it writes anything. Its error message carries the agent's [triage] marker on its
# own line (Databricks keeps no stdout for notebook tasks, so the marker goes in the error). When the agent's approved
# repair re-runs it, repair_count is 1 and the step succeeds.

# COMMAND ----------

dbutils.widgets.text("step", "")
dbutils.widgets.text("run_date", "")
dbutils.widgets.text("repair_count", "0")

STEP = dbutils.widgets.get("step")
RUN_DATE = dbutils.widgets.get("run_date")
REPAIR_COUNT = dbutils.widgets.get("repair_count")
SCHEMA = "triage_demo"

if STEP not in ("extract", "transform", "load_gold", "publish_summary", "check_reachable") or not RUN_DATE:
    raise ValueError(f"unknown step {STEP!r} or missing run_date {RUN_DATE!r}")
print(f"[demo] step={STEP} run_date={RUN_DATE} repair_count={REPAIR_COUNT}")

# COMMAND ----------

from pyspark.sql import functions as F

ONLY_THIS_DATE = f"run_date = '{RUN_DATE}'"


def overwrite_this_date(df, table):
    """Replace only this run's date in a Delta table: the same input always gives the same final rows."""
    (df.write.format("delta").mode("overwrite").option("replaceWhere", ONLY_THIS_DATE)
     .saveAsTable(f"{SCHEMA}.job_{table}"))
    print(f"[demo] wrote {df.count()} row(s) for {RUN_DATE} to {SCHEMA}.job_{table}")


# COMMAND ----------

if STEP == "check_reachable":
    # Runs only after load_gold failed (run_if AT_LEAST_ONE_FAILED), on the same compute. Reads nothing of the demo
    # data and writes nothing: its success is the agent's (INFERRED) evidence that the compute works again.
    spark.sql("SELECT 1").collect()
    print("[demo] compute reachable")

elif STEP == "extract":
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {SCHEMA}")
    rows = [(f"o-{RUN_DATE}-{i}", f"c-{i % 4}", ["north", "south", "east", "west"][i % 4], 10.0 * (i + 1))
            for i in range(12)]
    bronze = (spark.createDataFrame(rows, "order_id string, customer_id string, region string, amount double")
              .withColumn("run_date", F.lit(RUN_DATE)))
    overwrite_this_date(bronze, "orders_bronze")

elif STEP == "transform":
    silver = (spark.table(f"{SCHEMA}.job_orders_bronze").where(ONLY_THIS_DATE)
              .where(F.col("amount") > 0).dropDuplicates(["order_id"]))
    overwrite_this_date(silver, "orders_silver")

elif STEP == "load_gold":
    if REPAIR_COUNT == "0":
        # Deliberate demo fault, before any write: nothing in gold has changed.
        raise ConnectionResetError("server closed the connection unexpectedly: Connection reset by peer while "
                                   "reading job_orders_silver\n"
                                   "[triage] target_write=none_confirmed failure_stage=pre_write")
    gold = (spark.table(f"{SCHEMA}.job_orders_silver").where(ONLY_THIS_DATE)
            .groupBy("run_date", "region").agg(F.count("*").alias("orders"), F.sum("amount").alias("revenue")))
    overwrite_this_date(gold, "orders_gold_by_region")

elif STEP == "publish_summary":
    summary = (spark.table(f"{SCHEMA}.job_orders_gold_by_region").where(ONLY_THIS_DATE)
               .groupBy("run_date").agg(F.sum("orders").alias("orders"), F.sum("revenue").alias("revenue")))
    overwrite_this_date(summary, "daily_summary")
