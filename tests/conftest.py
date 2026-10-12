"""Test-wide guard: the suite never uses a real LLM, whatever a developer's local .env contains.

Some entry points (the API, the CLI, the evaluator's command line) call ``load_dotenv()``, which never
overrides a variable that is already set. Setting the LLM keys to empty values here, before any test runs,
means a local .env with real keys can never make a test send billed requests. Tests that need a key set
one explicitly with ``monkeypatch``.
"""

import os

for _name in ("ANTHROPIC_API_KEY", "OPENAI_API_KEY"):
    os.environ[_name] = ""
os.environ["LLM_PROVIDER"] = "auto"
