"""Normalizer and deterministic pre-classifier (Part E)."""

import pytest

from core.evidence.normalizer import NormalizedSignal as N
from core.models import ReadCapability
from core.taxonomy import FailureCategory as FC
from core.taxonomy.preclassifier import preclassify


@pytest.mark.parametrize(
    "text,signal,candidates",
    [
        ("AnalysisException: Column 'amount' not found", N.SCHEMA_COLUMN_MISMATCH,
         [FC.SOURCE_SCHEMA_DRIFT, FC.CODE_LOGIC_BUG, FC.CONFIGURATION]),
        ("cannot resolve column foo", N.SCHEMA_COLUMN_MISMATCH, None),
        ("unresolved column bar", N.SCHEMA_COLUMN_MISMATCH, None),
        ("invalid column reference x", N.SCHEMA_COLUMN_MISMATCH, None),
        ("ERROR: permission denied for table orders", N.AUTHORIZATION_FAILURE, [FC.SECURITY_AUTHORIZATION]),
        ("Access Denied (Service: S3)", N.AUTHORIZATION_FAILURE, None),
        ("HTTP 403 Forbidden", N.AUTHORIZATION_FAILURE, None),
        ("java.lang.OutOfMemoryError: out of memory", N.RESOURCE_MEMORY_FAILURE,
         [FC.RESOURCE_QUOTA, FC.VOLUME_ANOMALY, FC.CODE_LOGIC_BUG]),
        ("container OOMKilled", N.RESOURCE_MEMORY_FAILURE, None),
        ("memory limit exceeded", N.RESOURCE_MEMORY_FAILURE, None),
        ("psycopg2.OperationalError: connection refused", N.NETWORK_CONNECTIVITY_FAILURE,
         [FC.NETWORK_CONNECTIVITY, FC.INFRASTRUCTURE]),
        ("ConnectionResetError: Connection reset by peer", N.NETWORK_CONNECTIVITY_FAILURE, None),
        ("unable to connect to host", N.NETWORK_CONNECTIVITY_FAILURE, None),
        ("Read timed out", N.TIMEOUT, [FC.NETWORK_CONNECTIVITY, FC.RESOURCE_QUOTA, FC.UPSTREAM_DEPENDENCY]),
        ("Timeout waiting for lock", N.TIMEOUT, None),
        ("Table or view not found: sales.orders", N.MISSING_OBJECT,
         [FC.CONFIGURATION, FC.SOURCE_SCHEMA_DRIFT, FC.UPSTREAM_DEPENDENCY]),
        ("object dbo.x does not exist", N.MISSING_OBJECT, None),
        ("Quota exceeded for project", N.QUOTA_EXCEEDED, [FC.RESOURCE_QUOTA]),
        ("429 rate limit", N.QUOTA_EXCEEDED, None),
        ("request throttled", N.QUOTA_EXCEEDED, None),
        ("DQ gate failed: null_rate > 5%", N.DQ_GATE_FAILURE, [FC.DATA_QUALITY]),
        ("Expectation failed: expect_column_values_to_not_be_null", N.DQ_GATE_FAILURE, None),
        ("task state: upstream_failed", N.UPSTREAM_FAILED, [FC.UPSTREAM_DEPENDENCY]),
        ("duplicate key value violates unique constraint", N.DUPLICATE_KEY,
         [FC.DATA_QUALITY, FC.CODE_LOGIC_BUG, FC.CONCURRENCY, FC.ORCHESTRATION_STATE]),
    ],
)
def test_signal_table(text, signal, candidates):
    results = preclassify(text)
    match = next(r for r in results if r.normalized_signal is signal)
    if candidates is not None:
        assert match.candidate_categories == candidates


def test_raw_signal_preserved():
    text = "line one\n2026-10-08 ERROR Connection reset by peer while reading\nline three"
    (r,) = preclassify(text)
    assert r.raw_signal == "2026-10-08 ERROR Connection reset by peer while reading"
    assert r.normalized_signal is N.NETWORK_CONNECTIVITY_FAILURE


def test_ambiguous_signals_populate_needs_evidence():
    (r,) = preclassify("Column 'x' not found")
    assert r.ambiguous and ReadCapability.SCHEMA in r.needs_evidence


def test_unambiguous_signals_need_no_extra_evidence():
    (r,) = preclassify("permission denied")
    assert not r.ambiguous and r.needs_evidence == []


def test_unrecognized_text_is_other_unknown_never_a_root_cause():
    (r,) = preclassify("something odd happened")
    assert r.normalized_signal is N.UNRECOGNIZED
    assert r.candidate_categories == [FC.OTHER_UNKNOWN]
    assert r.needs_evidence


def test_multiple_signals_in_one_text():
    signals = {r.normalized_signal for r in preclassify("connection reset ... then timed out")}
    assert {N.NETWORK_CONNECTIVITY_FAILURE, N.TIMEOUT} <= signals


@pytest.mark.parametrize(
    "text,signal",
    [
        # vendor / framework spellings seen in real task logs
        ("pyspark.errors.exceptions.captured.AnalysisException: [UNRESOLVED_COLUMN.WITH_SUGGESTION] `amt`",
         N.SCHEMA_COLUMN_MISMATCH),
        ('psycopg2.errors.UndefinedColumn: column "amount" does not exist', N.SCHEMA_COLUMN_MISMATCH),
        ("sqlite3.OperationalError: no such column: amount", N.SCHEMA_COLUMN_MISMATCH),
        ("pymysql.err.OperationalError: (1054, \"Unknown column 'amt' in 'field list'\")", N.SCHEMA_COLUMN_MISMATCH),
        ("Invalid column name 'amount'.", N.SCHEMA_COLUMN_MISMATCH),
        ("botocore.exceptions.ClientError: An error occurred (AccessDenied) when calling GetObject",
         N.AUTHORIZATION_FAILURE),
        ("HTTP 401 Unauthorized", N.AUTHORIZATION_FAILURE),
        ("snowflake: Insufficient privileges to operate on schema RAW", N.AUTHORIZATION_FAILURE),
        ("The security token included in the request is expired (ExpiredToken)", N.AUTHORIZATION_FAILURE),
        ("java.lang.OutOfMemoryError: Java heap space", N.RESOURCE_MEMORY_FAILURE),
        ("MemoryError", N.RESOURCE_MEMORY_FAILURE),
        ("OSError: [Errno 12] Cannot allocate memory", N.RESOURCE_MEMORY_FAILURE),
        ("ConnectionResetError: [Errno 104] Connection reset by peer", N.NETWORK_CONNECTIVITY_FAILURE),
        ("requests.exceptions.ConnectionError: ('Connection aborted.', RemoteDisconnected('Remote end closed "
         "connection without response'))", N.NETWORK_CONNECTIVITY_FAILURE),
        ("socket.gaierror: [Errno -2] Name or service not known", N.NETWORK_CONNECTIVITY_FAILURE),
        ("Temporary failure in name resolution", N.NETWORK_CONNECTIVITY_FAILURE),
        ("psycopg2.OperationalError: server closed the connection unexpectedly", N.NETWORK_CONNECTIVITY_FAILURE),
        ("BrokenPipeError: [Errno 32] Broken pipe", N.NETWORK_CONNECTIVITY_FAILURE),
        ("airflow.exceptions.AirflowTaskTimeout: Timeout, PID: 4242", N.TIMEOUT),
        ("TimeoutError: [Errno 110]", N.TIMEOUT),
        ("grpc: DEADLINE_EXCEEDED: Deadline Exceeded", N.TIMEOUT),
        ("connect ETIMEDOUT 10.0.0.5:5432", N.TIMEOUT),
        ('psycopg2.errors.UndefinedTable: relation "sales.orders" does not exist', N.MISSING_OBJECT),
        ("pymysql.err.ProgrammingError: (1146, \"Table 'dw.orders' doesn't exist\")", N.MISSING_OBJECT),
        ("sqlite3.OperationalError: no such table: orders", N.MISSING_OBJECT),
        ("botocore.errorfactory.NoSuchKey: The specified key does not exist.", N.MISSING_OBJECT),
        ("[TABLE_OR_VIEW_NOT_FOUND] The table or view `raw`.`orders` cannot be found", N.MISSING_OBJECT),
        ("Invalid object name 'dbo.orders'.", N.MISSING_OBJECT),
        # Databricks, seen on the owner's own pipeline (Stage 1, 2026-11-09)
        ("Unexpected failure while fetching notebook at /Workspace/Users/a/retail/04_tables: Notebook not found: "
         "Workspace/Users/a/retail/04_tables", N.MISSING_OBJECT),
        ('{"error_code":"RESOURCE_DOES_NOT_EXIST","message":"Path (/Workspace/x) does not exist."}', N.MISSING_OBJECT),
        ("HTTP 429 Too Many Requests", N.QUOTA_EXCEEDED),
        ("google.api_core.exceptions.ResourceExhausted: 429 RESOURCE_EXHAUSTED", N.QUOTA_EXCEEDED),
        ("botocore.exceptions.ClientError: An error occurred (ThrottlingException)", N.QUOTA_EXCEEDED),
        ("Data quality check failed: orders.null_rate=0.12", N.DQ_GATE_FAILURE),
        ("Failure in test not_null_orders_order_id (models/schema.yml)", N.DQ_GATE_FAILURE),
        ("Dependencies not met: 1 upstream task has failed", N.UPSTREAM_FAILED),
        ("pymysql.err.IntegrityError: (1062, \"Duplicate entry '42' for key 'PRIMARY'\")", N.DUPLICATE_KEY),
        ("Violation of PRIMARY KEY constraint 'PK_orders'.", N.DUPLICATE_KEY),
    ],
)
def test_real_world_spellings(text, signal):
    assert signal in {r.normalized_signal for r in preclassify(text)}


@pytest.mark.parametrize("text", [
    "INFO - Task exited with return code 0",
    "Marking task as SUCCESS. dag_id=sales_etl, task_id=load",
    "Starting attempt 1 of 3",
    "Notebook found at /Workspace/Users/a/retail/04_tables",
    "Imported notebook 04_tables; 0 resources removed",
])
def test_benign_lines_stay_unrecognized(text):
    assert [r.normalized_signal for r in preclassify(text)] == [N.UNRECOGNIZED]
