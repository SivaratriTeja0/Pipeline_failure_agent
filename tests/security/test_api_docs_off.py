"""SPEC Part O, I25: outside DEMO_MODE the interactive API docs and the OpenAPI schema (/docs, /redoc,
/openapi.json) are not served, with or without a token. In DEMO_MODE they stay available for exploring the demo."""

import pytest

from tests.api_helpers import build_api

DOCS = ("/docs", "/redoc", "/openapi.json")


@pytest.mark.parametrize("path", DOCS)
def test_I25_outside_demo_mode_the_api_docs_and_schema_are_not_served(path):
    api = build_api(live=True)  # DEMO_MODE=false
    assert api.container.settings.demo_mode is False
    assert api.client.get(path).status_code == 404
    assert api.get(path, who="human-admin").status_code == 404  # not even for an authenticated ADMIN


@pytest.mark.parametrize("path", DOCS)
def test_in_demo_mode_the_api_docs_are_served(path):
    api = build_api()  # DEMO_MODE=true
    assert api.container.settings.demo_mode is True
    assert api.client.get(path).status_code == 200


def test_outside_demo_mode_the_api_itself_still_works():
    api = build_api(live=True)
    assert api.client.get("/health").status_code == 200
    assert api.get("/pipelines", who="human-viewer").status_code == 200
