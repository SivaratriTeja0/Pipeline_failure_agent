"""A-12: Settings reports the auth provider's real status instead of a hard-coded 'ok'."""

from security.auth import AuthProviderUnavailableError
from tests.api_helpers import build_api


def test_settings_reports_auth_provider_ok_when_lookups_work():
    api = build_api()
    assert api.get("/settings").json()["auth_provider_ok"] is True


def test_settings_reports_auth_provider_unavailable_when_lookups_fail():
    api = build_api()

    def broken(principal_id):
        raise AuthProviderUnavailableError("principal store unavailable")

    api.container.auth.lookup = broken  # authentication still works; approver lookups (used before execution) fail
    assert api.get("/settings").json()["auth_provider_ok"] is False
