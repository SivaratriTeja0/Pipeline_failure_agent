#!/usr/bin/env bash
# Least-privilege users for the agent (run inside the live-test Airflow container).
#   triage_reader : Viewer role         -> the connection's read credentials  (GET only)
#   triage_writer : TriageClear role    -> the connection's write credentials (clear task instances only)
# Passwords come from the environment of this shell; nothing is hard-coded.
set -euo pipefail
: "${TRIAGE_READER_PASSWORD:?set TRIAGE_READER_PASSWORD}"
: "${TRIAGE_WRITER_PASSWORD:?set TRIAGE_WRITER_PASSWORD}"

airflow roles create TriageClear || true
# POST /dags/{dag_id}/clearTaskInstances is guarded by requires_access_dag("PUT", TASK_INSTANCE), which the
# Airflow 2.10 FAB auth manager maps to can_edit on DAGs, DAG Runs AND Task Instances (verified against
# apache/airflow:2.10.5). Airflow has no narrower clear-only permission; the agent's action client itself
# refuses every request except POST .../clearTaskInstances.
airflow roles add-perms TriageClear -a can_read -r "DAGs" "DAG Runs" "Task Instances" "Task Logs"
airflow roles add-perms TriageClear -a can_edit -r "DAGs" "DAG Runs" "Task Instances"

airflow users create --role Viewer --username triage_reader --password "$TRIAGE_READER_PASSWORD" \
  --firstname triage --lastname reader --email triage-reader@example.invalid || true
airflow users create --role TriageClear --username triage_writer --password "$TRIAGE_WRITER_PASSWORD" \
  --firstname triage --lastname writer --email triage-writer@example.invalid || true
echo "created triage_reader (Viewer) and triage_writer (TriageClear)"
