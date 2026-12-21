"""Connect a platform's Delete card (SPEC Part X): shown only to a HUMAN ADMIN; the button stays disabled until the
connection's exact name is typed; nothing is sent until it is pressed; then the connection is gone."""

import httpx

from tests.integration.test_servers_start import api_server, app_for  # noqa: F401 - api_server is a fixture

NAME = "Old Airflow"


def connections(url: str) -> list[dict]:
    return httpx.get(f"{url}/airflow-connections", headers={"X-Demo-Principal": "demo-admin"}, timeout=60).json()


def create(url: str) -> str:
    created = httpx.post(f"{url}/airflow-connections", headers={"X-Demo-Principal": "demo-engineer"}, timeout=60,
                         json={"name": NAME, "base_url": "http://fake-airflow", "environment": "development",
                               "username": "env:UI_TEST_AIRFLOW_USERNAME",
                               "password": "env:UI_TEST_AIRFLOW_PASSWORD"})
    assert created.status_code == 201, created.text
    return created.json()["connection_id"]


def shown(at) -> str:
    return " ".join(m.value for m in at.markdown)


def test_delete_card_is_shown_only_to_a_human_admin(api_server):
    url, _ = api_server
    cid = create(url)
    engineer = app_for(url, "Connect a platform", principal="demo-engineer")
    assert "Delete a connection" not in shown(engineer)
    assert not [b for b in engineer.button if b.label == "Delete connection"]
    assert cid in [c["connection_id"] for c in connections(url)]


def test_delete_needs_the_exact_name_and_sends_nothing_until_pressed(api_server):
    url, _ = api_server
    cid = create(url)
    at = app_for(url, "Connect a platform", principal="demo-admin")
    assert "Delete a connection" in shown(at)
    at.selectbox(key="delete-conn-pick").set_value(cid).run()
    warnings = " ".join(w.value for w in at.warning)
    assert "cannot be undone" in warnings and "Nothing is sent to Airflow" in warnings
    button = at.button(key="delete-conn")
    assert button.disabled

    at.text_input(key="delete-confirm").set_value("old airflow").run()
    assert at.button(key="delete-conn").disabled
    assert cid in [c["connection_id"] for c in connections(url)]  # nothing sent

    at.text_input(key="delete-confirm").set_value(NAME).run()
    assert not at.button(key="delete-conn").disabled
    assert cid in [c["connection_id"] for c in connections(url)]  # typing alone sends nothing
    at.button(key="delete-conn").click().run()
    assert not at.exception, [e.value for e in at.exception]
    assert cid not in [c["connection_id"] for c in connections(url)]
    assert any("Deleted" in s.value for s in at.success), [s.value for s in at.success]
