"""FAKE AIRFLOW (DEMO) only: a connection whose write access is verified, for running LIVE healing against the
in-process fake without a real connection (the demo scenarios, the offline evaluation and orchestrator-level tests).

In LIVE, a plan can be approved and executed only through a connection's verified write access (SPEC B5). A real
deployment gets it from api.connections (credentials saved by a customer ADMIN, resolved and fingerprinted at each
use). Here the binding is fixed and labelled; ``problem`` lets a test make it unusable. The fingerprint below is a
fixed placeholder, not derived from any credential.
"""

from actions.write_access import CredentialBinding, WriteAccessView

FAKE_CONNECTION_ID = "conn-00000000fa4e"  # FAKE AIRFLOW (DEMO)
FAKE_FINGERPRINT = "0" * 63 + "1"


class FakeVerifiedWriteAccess:
    """Write access verified for credential version 1 of FAKE_CONNECTION_ID (FAKE AIRFLOW (DEMO))."""

    label = "FAKE AIRFLOW (DEMO)"

    def __init__(self, connection_id: str = FAKE_CONNECTION_ID) -> None:
        self.connection_id = connection_id
        self.binding = CredentialBinding(connection_id=connection_id, credential_version=1,
                                         fingerprint=FAKE_FINGERPRINT)
        self.problem: str | None = None
        self.rejected: list[int] = []

    def inspect(self, *, probe: bool) -> WriteAccessView:
        return WriteAccessView(binding=self.binding, problems=[self.problem] if self.problem else [])

    def credentials_rejected(self, status: int) -> None:
        self.rejected.append(status)
        self.problem = f"write access not verified for the current credentials: use Test write access (write " \
                       f"credentials rejected by Airflow ({status}))"
