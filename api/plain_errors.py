"""Plain refusals (new-user improvements): what went wrong in plain words and, when only the server's operator can
change it, "ask the person who runs this agent". URL refusals never echo the host the caller typed."""

from security.url_safety import UnsafeUrlError

ASK = "ask the person who runs this agent"

# UnsafeUrlError.rule -> (plain text, whether a server setting could allow it)
URL_TEXT: dict[str, tuple[str, bool]] = {
    "private": ("this address is on a private or internal network, which this server allows only for hosts it "
                "lists (AIRFLOW_ALLOWED_HOSTS)", True),
    "loopback": ("this address points at the agent's own server, which is allowed only in a demo for a listed host",
                 True),
    "metadata": ("this is a link-local or cloud-metadata address, which is never allowed", False),
    "reserved": ("this is an unspecified, multicast or reserved address, which is never allowed", False),
    "unresolvable": ("the Airflow host could not be found from this server: check the URL", False),
}


def with_ask(text: str, operator: bool) -> str:
    """The text as one sentence, ending with the operator hint when only the operator can fix it."""
    text = text.rstrip(". ")
    return f"{text}: {ASK}." if operator else f"{text}."


def url_refusal(exc: UnsafeUrlError) -> tuple[str, str]:
    """(plain text, reason code) for a refused URL. A rule without a plain text keeps the rule's own message, which
    describes the URL's form (scheme, credentials, query, port) and never its host."""
    rule = getattr(exc, "rule", "invalid")
    if rule in URL_TEXT:
        text, operator = URL_TEXT[rule]
        return with_ask(text, operator), f"url_{rule}"
    return with_ask(str(exc), False), "url_invalid"


def operator_hint(exc: Exception) -> str:
    """The error's own message (which names a variable or setting, never a value), with the operator hint when the
    error says only the operator can fix it."""
    return with_ask(str(exc), bool(getattr(exc, "operator", False)))
