"""No response body or header value from Airflow reaches a log through an error.

AirflowResponseError's own message is built from fixed text, the status, the model name and a code-built path. Its
chained cause would carry a snippet of the body (a pydantic ValidationError keeps ``input_value``), so the three
decode sites raise ``from None``: no cause, no context, nothing to print in a traceback. An adapter error that
escapes a route gets a fixed 502 and a log line with its type only.
"""

import logging
import traceback

import httpx
import pytest

from adapters.airflow.client import AirflowReadClient, AirflowReadConfig, AirflowResponseError
from adapters.base.interfaces import AdapterError
from tests.api_helpers import build_api

BODY = "planted-response-body-marker"
HEADER = "planted-header-marker"


def client(api_version: str, handler) -> AirflowReadClient:
    http = httpx.Client(base_url="http://airflow.test", transport=httpx.MockTransport(handler))
    return AirflowReadClient(AirflowReadConfig(base_url="http://airflow.test", api_version=api_version), http=http)


def respond(content: bytes | str, content_type: str = "application/json"):
    def handler(request):
        return httpx.Response(200, content=content, headers={"Content-Type": content_type, "X-Planted": HEADER})
    return handler


def assert_bare(exc: BaseException) -> None:
    printed = "".join(traceback.format_exception(exc))
    assert exc.__cause__ is None and exc.__suppress_context__ is True
    assert BODY not in printed and HEADER not in printed
    assert BODY not in str(exc) and HEADER not in str(exc)


@pytest.mark.parametrize("payload", [f'{{"version": 7, "git_version": "{BODY}"}}', f"<html>{BODY}</html>",
                                     f'{{"wrong": "{BODY}"}}'])
def test_a_response_that_does_not_match_the_model_carries_no_body(payload):
    with pytest.raises(AirflowResponseError) as caught:
        client("v1", respond(payload)).version()
    assert_bare(caught.value)
    assert "ValidationError" in str(caught.value) or "JSONDecodeError" in str(caught.value) \
        or "ValueError" in str(caught.value)  # the cause's type name only


@pytest.mark.parametrize("payload", [b"\xff\xfe" + BODY.encode(), f'{{"no_content": "{BODY}"}}'.encode()])
def test_a_dag_source_that_cannot_be_decoded_carries_no_body(payload):
    with pytest.raises(AirflowResponseError) as caught:
        client("v1", respond(payload)).get_dag_source("sales_etl", file_token="abc.def")
    assert_bare(caught.value)


def test_an_airflow_3_log_that_is_not_json_carries_no_body():
    with pytest.raises(AirflowResponseError) as caught:
        client("v2", respond(f"not json {BODY}")).get_task_log("sales_etl", "manual__1", "load", 1)
    assert_bare(caught.value)


def test_an_adapter_error_escaping_a_route_gets_a_fixed_502_and_a_log_line_with_its_type_only(caplog):
    caplog.set_level(logging.DEBUG)
    api = build_api()

    def boom():
        try:
            raise ValueError(f"cause with {BODY}")
        except ValueError as exc:
            raise AdapterError(f"wrapper {BODY}") from exc
    api.client.app.add_api_route("/__adapter_boom", boom, methods=["GET"])
    response = api.client.get("/__adapter_boom")
    assert response.status_code == 502
    assert response.json() == {"detail": "Airflow could not be read"}
    logged = "\n".join(r.getMessage() + " " + str(r.__dict__) for r in caplog.records)
    assert "adapter_error" in logged and "AdapterError" in logged
    assert BODY not in logged and BODY not in response.text
