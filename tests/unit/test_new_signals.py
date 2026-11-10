"""Phase 2.2 (SPEC Part E, amended): nine new pre-classifier signals.

Each new signal is recognised in its real-world spellings, is read before the generic signal the same line would
also match (a lock wait timeout is lock contention, not a network timeout), never fires on harmless text, keeps the
raw line, and maps to the amended candidates. Manual-only signals never point at an automatable reading.
"""

import pytest

from agent.mock_llm import SIGNAL_SUBCATEGORY
from core.evidence.normalizer import NormalizedSignal as NS
from core.remediation.classification import _is_automatable_category
from core.taxonomy.categories import FailureCategory as FC, is_valid_subcategory
from core.taxonomy.preclassifier import preclassify

EXAMPLES = {
    NS.IMPORT_FAILURE: ["ModuleNotFoundError: No module named 'pandas_gbq'",
                        "ImportError: cannot import name 'BigQueryHook' from 'airflow.providers.google'"],
    NS.PROCESS_KILLED: ["INFO - Task exited with return code -9", "Process finished with exit code 137",
                        "ERROR - Received SIGKILL, terminating", "Negsignal.SIGKILL", "Killed"],
    NS.DISK_FULL: ["OSError: [Errno 28] No space left on device", "ENOSPC: no space left on device, write",
                   "Disk quota exceeded while writing /tmp/part-0001"],
    NS.TLS_FAILURE: ["ssl.SSLCertVerificationError: [SSL: CERTIFICATE_VERIFY_FAILED] certificate verify failed",
                     "requests.exceptions.SSLError: HTTPSConnectionPool(host='api.example.com', port=443)",
                     "x509: certificate has expired or is not yet valid"],
    NS.LOCK_CONTENTION: ["psycopg2.errors.DeadlockDetected: deadlock detected",
                         'could not obtain lock on relation "orders"',
                         "Lock wait timeout exceeded; try restarting transaction",
                         "psycopg2.errors.LockNotAvailable: canceling statement due to lock timeout"],
    NS.UNDEFINED_CONNECTION: ["airflow.exceptions.AirflowNotFoundException: The conn_id `warehouse_prod` isn't "
                              "defined"],
    NS.MISSING_VARIABLE: ["KeyError: 'Variable sales_threshold does not exist'",
                          # Airflow 3.3.2, seen on the owner's own Airflow (Stage 1, 2026-11-09)
                          "AirflowRuntimeError: VARIABLE_NOT_FOUND: {'message': 'Variable retail_dashboard_job_id "
                          "not found'}",
                          "Variable `sales_threshold` not found"],
    NS.WORKER_LOST: ["billiard.exceptions.WorkerLostError: Worker exited prematurely: signal 15",
                     "Pod etl-load-7f9c was evicted", "The node was low on resource: memory.",
                     "celery worker lost while running task"],
    NS.ZOMBIE_TASK: ["Detected zombie job: {'dag_id': 'sales_etl', 'task_id': 'load'}",
                     "TaskInstance sales_etl.load was detected as zombie",
                     "Task instance was killed externally"],
    # Part E (2026-11-09), the owner's real Databricks failure: only the error code counts
    NS.INVALID_PARAMETER_VALUE: [
        'DatabricksApiError: Response: {"error_code":"INVALID_PARAMETER_VALUE","message":"One of job_cluster_key, '
        'new_cluster, or existing_cluster_id must be specified."}, Status Code: 400'],
}

CANDIDATES = {
    NS.IMPORT_FAILURE: [FC.CODE_LOGIC_BUG, FC.CONFIGURATION],
    NS.PROCESS_KILLED: [FC.RESOURCE_QUOTA, FC.INFRASTRUCTURE],
    NS.DISK_FULL: [FC.INFRASTRUCTURE, FC.RESOURCE_QUOTA],
    NS.TLS_FAILURE: [FC.CONFIGURATION, FC.NETWORK_CONNECTIVITY, FC.SECURITY_AUTHORIZATION],
    NS.LOCK_CONTENTION: [FC.CONCURRENCY, FC.INFRASTRUCTURE],
    NS.UNDEFINED_CONNECTION: [FC.CONFIGURATION],
    NS.MISSING_VARIABLE: [FC.CONFIGURATION],
    NS.WORKER_LOST: [FC.INFRASTRUCTURE, FC.RESOURCE_QUOTA],
    NS.ZOMBIE_TASK: [FC.ORCHESTRATION_STATE, FC.INFRASTRUCTURE],
    NS.INVALID_PARAMETER_VALUE: [FC.CONFIGURATION, FC.CODE_LOGIC_BUG],
}

SUBCATEGORY = {NS.IMPORT_FAILURE: None, NS.PROCESS_KILLED: "memory", NS.DISK_FULL: "disk_full",
               NS.TLS_FAILURE: "bad_connection_config", NS.LOCK_CONTENTION: "lock_contention",
               NS.UNDEFINED_CONNECTION: "missing_object", NS.MISSING_VARIABLE: "missing_object",
               NS.WORKER_LOST: "node_loss", NS.ZOMBIE_TASK: "scheduler_issue",
               NS.INVALID_PARAMETER_VALUE: "wrong_parameter"}

MANUAL_ONLY = {NS.IMPORT_FAILURE, NS.PROCESS_KILLED, NS.DISK_FULL, NS.TLS_FAILURE, NS.UNDEFINED_CONNECTION,
               NS.MISSING_VARIABLE, NS.INVALID_PARAMETER_VALUE}


@pytest.mark.parametrize("signal, text", [(s, t) for s, texts in EXAMPLES.items() for t in texts])
def test_each_new_signal_is_read_first_with_its_candidates_and_raw_line(signal, text):
    log = f"[2026-10-14T00:00:00] INFO - running\n{text}\n[2026-10-14T00:00:01] INFO - done"
    first = preclassify(log)[0]
    assert first.normalized_signal is signal, [s.normalized_signal for s in preclassify(log)]
    assert first.candidate_categories == CANDIDATES[signal]
    assert first.raw_signal == text  # the whole original line, never rewritten


@pytest.mark.parametrize("text", [
    "Uploaded the TLS certificate to the vault", "Acquired advisory lock in 2ms", "Import of 3 files completed",
    "Killed 3 idle sessions", "Variable sales_threshold = 5", "Variable sales_threshold found",
    "Variable not found in cache, using the default", "Disk usage at 40%", "conn_id warehouse_prod resolved",
    "worker started", "Evicted 3 keys from the cache", "No zombie processes found",
])
def test_harmless_text_never_fires_a_new_signal(text):
    assert not {s.normalized_signal for s in preclassify(text)} & set(EXAMPLES)


@pytest.mark.parametrize("text", [
    "requests.exceptions.HTTPError: 400 Client Error: Bad Request for url: https://example.cloud.databricks.com/api/2.2"
    "/jobs/runs/submit",
    "Status Code: 400", "HTTP 400 Bad Request", "One of job_cluster_key, new_cluster, or existing_cluster_id must be "
    "specified.", "invalid parameter value for cluster_id", "invalid_parameter_value",
])
def test_a_bare_http_400_is_not_an_invalid_parameter_value(text):
    """SPEC Part E: only the error code INVALID_PARAMETER_VALUE matches; no other wording, and not lower case."""
    assert NS.INVALID_PARAMETER_VALUE not in {s.normalized_signal for s in preclassify(text)}


def test_the_mock_reading_of_each_new_signal_is_a_valid_subcategory_of_its_first_candidate():
    for signal, sub in SUBCATEGORY.items():
        assert SIGNAL_SUBCATEGORY[signal.value] == sub
        assert is_valid_subcategory(CANDIDATES[signal][0], sub)


def test_manual_only_signals_never_point_at_an_automatable_reading():
    for signal in MANUAL_ONLY:
        assert not _is_automatable_category(CANDIDATES[signal][0], SUBCATEGORY[signal]), signal
    # Already automatable categories in SPEC L1; they still need cause-cleared evidence and a provably safe rerun.
    assert _is_automatable_category(FC.INFRASTRUCTURE, "node_loss")
    assert _is_automatable_category(FC.ORCHESTRATION_STATE, "scheduler_issue")


def test_the_hero_failure_still_reads_as_a_network_failure():
    log = ("psycopg2.OperationalError: server closed the connection unexpectedly: Connection reset by peer\n"
           "[2026-10-09T00:04:10+00:00] INFO - Marking task as FAILED. dag_id=sales_etl, task_id=load")
    assert preclassify(log)[0].normalized_signal is NS.NETWORK_CONNECTIVITY_FAILURE
