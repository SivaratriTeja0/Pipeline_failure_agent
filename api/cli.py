"""Administrative CLI for the TokenAuthProvider (spec L5).

    python -m api.cli bootstrap-admin --id admin   (the first HUMAN ADMIN, only while none is enabled; prompts)
    python -m api.cli create-principal --id alice --type HUMAN --roles ENGINEER,APPROVER
    python -m api.cli list-principals
    python -m api.cli disable-principal --id alice      (ends its sessions and voids its token at once)
    python -m api.cli enable-principal --id alice       (earlier sessions and tokens stay void)
    python -m api.cli set-roles --id alice --roles VIEWER
    python -m api.cli set-password --id alice          (prompts; HUMAN principals only, for UI sign-in)
    python -m api.cli unlock-principal --id alice      (clears a sign-in lock; the password is kept)
    python -m api.cli export-labelled --out labelled.jsonl  (incidents engineers gave feedback on)
    python -m api.cli generate-secrets-key               (a Fernet key for SECRETS_ENCRYPTION_KEY)
    python -m api.cli db-check                             (which database DATABASE_URL points to, row counts)
    python -m api.cli copy-db --from sqlite:///./triage.db (copy everything into an EMPTY DATABASE_URL)
    python -m api.cli purge --dry-run | --apply         (remove the text of incidents closed > RETENTION_DAYS)
    python -m api.cli backup <file>                     (SQLite: a consistent copy plus <file>.manifest.json)
    python -m api.cli restore <file>                    (a backup into an EMPTY DATABASE_URL; checks, then verifies)

The bearer token is printed exactly once at creation; only its SHA-256 hash is stored. Passwords are
stored only as salted scrypt hashes; setting one ends that principal's existing sign-in sessions. Uses
DATABASE_URL (default sqlite:///./triage.db).

Every principal change (create, roles, disable, enable, password) is written to the hash-chained audit log, by
"operator (CLI)", naming the principal and the change and never the password or token (SPEC A8, I25). The last
enabled HUMAN ADMIN cannot be disabled or lose ADMIN (SPEC Part O). Passwords are typed at a prompt (twice) or read
from stdin; they are never a command-line argument or an environment variable.
"""

import argparse
import getpass
import json
import logging
import sys
from pathlib import Path

from dotenv import load_dotenv

from core.config import Settings
from core.models.base import utcnow
from core.models.enums import AuditEventType, PrincipalType, Role
from core.models.report import UniversalTriageReport
from core.remediation.audit import AuditLog
from database.repository import Database, Repository, SqlAuditStore, SqlCredentialStore, SqlPrincipalStore, redacted
from database.backup import BackupError, RestoreError, backup, restore
from database.retention import purge
from database.schema import SchemaVersionError, database_label, require_current
from database.transfer import TransferError, copy_database, table_counts
from evaluation.feedback import LABELS
from security.secret_store import SecretStore
from security.auth import OPERATOR_CLI, PasswordLogin, PasswordPolicyError, create_principal
from security.user_admin import UserAdmin, UserAdminError


def _roles(raw: str) -> frozenset[Role]:
    try:
        return frozenset(Role(r.strip().upper()) for r in raw.split(",") if r.strip())
    except ValueError as exc:
        raise SystemExit(f"invalid role in {raw!r}; valid: {[r.value for r in Role]}") from exc


def labelled_case(report: UniversalTriageReport) -> dict:
    """One evaluation case: what the agent concluded, and what the engineer said was true.

    Evidence is summarised by category, signal and description only; raw log values stay in the database.
    """
    return {
        "incident_id": report.incident_id, "pipeline_id": report.pipeline_id, "platform": report.platform,
        "task_id": report.task_id, "execution_id": report.execution_id, "llm_mode": report.llm_mode.value,
        "predicted": {"failure_category": report.failure_category.value,
                      "failure_subcategory": report.failure_subcategory, "confidence": report.confidence.value,
                      "root_cause": report.root_cause.text, "remediation_class": report.remediation_class.value,
                      "rerun_safety": report.rerun_safety.value},
        "label": {"feedback_status": report.feedback_status, "actual_root_cause": report.actual_root_cause,
                  "human_note": report.human_note},
        "evidence": [{"category": e.category.value, "normalized_signal": e.normalized_signal,
                      "description": e.description, "reliability": e.reliability.value} for e in report.evidence],
    }


def _open(url: str, label: str) -> Database | None:
    """Connect, or explain briefly. Driver errors are not printed: a mis-parsed URL can put part of the
    password into the error text (e.g. as the 'host')."""
    try:
        return Database(url)
    except Exception as exc:
        print(f"cannot connect to the {label} database ({type(exc).__name__}).", file=sys.stderr)
        if url.split("://", 1)[-1].count("@") > 1:
            print("hint: the URL contains more than one '@'. Special characters in the user name or password must "
                  "be percent-encoded: @ -> %40, : -> %3A, / -> %2F, # -> %23, ? -> %3F, % -> %25.", file=sys.stderr)
        return None


KEY_WARNING = ("WARNING: this is a new, random SECRETS_ENCRYPTION_KEY. Store it only in your secrets manager or in "
               ".env (never in Git, a ticket, a chat or a document). Losing it makes stored credentials unreadable; "
               "anyone who has it can read them.")


def main(argv: list[str] | None = None) -> int:
    load_dotenv()
    # The audit chain records every change; its INFO log lines would only clutter the operator's screen.
    logging.getLogger("core.remediation.audit").setLevel(logging.WARNING)
    parser = argparse.ArgumentParser(prog="python -m api.cli")
    sub = parser.add_subparsers(dest="command", required=True)
    bootstrap = sub.add_parser("bootstrap-admin", help="create the first HUMAN ADMIN (only while none is enabled)")
    bootstrap.add_argument("--id", required=True)
    bootstrap.add_argument("--password-stdin", action="store_true", help="read the password from stdin")
    create = sub.add_parser("create-principal", help="create a principal (SERVICE for automation); prints its API token once")
    create.add_argument("--id", required=True)
    create.add_argument("--type", choices=[t.value for t in PrincipalType], default="HUMAN")
    create.add_argument("--roles", required=True, help="comma-separated: VIEWER,ENGINEER,APPROVER,ADMIN")
    sub.add_parser("list-principals", help="list every principal with its type and roles")
    disable = sub.add_parser("disable-principal", help="disable a principal; its sessions and token stop working at once")
    disable.add_argument("--id", required=True)
    enable = sub.add_parser("enable-principal", help="enable a principal again; it signs in afresh")
    enable.add_argument("--id", required=True)
    roles = sub.add_parser("set-roles", help="replace a principal's roles (comma-separated)")
    roles.add_argument("--id", required=True)
    roles.add_argument("--roles", required=True)
    unlock = sub.add_parser("unlock-principal", help="clear a sign-in lock and the failure count; keeps the password")
    unlock.add_argument("--id", required=True)
    password = sub.add_parser("set-password", help="set a HUMAN principal's password (prompts twice); ends its sessions")
    password.add_argument("--id", required=True)
    password.add_argument("--password-stdin", action="store_true", help="read the password from stdin")
    export = sub.add_parser("export-labelled", help="write human-labelled incidents as JSONL evaluation cases")
    export.add_argument("--out", required=True, type=Path)
    sub.add_parser("generate-secrets-key", help="print a new Fernet key for SECRETS_ENCRYPTION_KEY")
    sub.add_parser("db-check", help="connect to DATABASE_URL, check its schema version, print row counts "
                                    "(never creates or alters tables in an existing database)")
    copy = sub.add_parser("copy-db", help="copy all tables from another database into an empty DATABASE_URL")
    copy.add_argument("--from", dest="source", required=True, help="source URL, e.g. sqlite:///./triage.db")
    retention = sub.add_parser("purge", help="remove the text of incidents closed longer than RETENTION_DAYS; "
                                             "schedule it daily")
    mode = retention.add_mutually_exclusive_group(required=True)
    mode.add_argument("--dry-run", action="store_true", help="list what would be purged; change nothing")
    mode.add_argument("--apply", action="store_true", help="purge, and record RETENTION_PURGED in the audit log")
    save = sub.add_parser("backup", help="SQLite: copy DATABASE_URL to a new file, with a manifest")
    save.add_argument("file", type=Path, help="the backup file to create; never overwritten")
    load = sub.add_parser("restore", help="copy a backup into an empty DATABASE_URL; never merges")
    load.add_argument("file", type=Path, help="the backup file; its .manifest.json must be beside it")
    args = parser.parse_args(argv)

    if args.command == "generate-secrets-key":
        print(SecretStore.generate_key())
        print(KEY_WARNING, file=sys.stderr)
        return 0
    url = Settings.from_env().database_url
    if args.command == "purge" and Settings.from_env().retention_days == 0:
        print("RETENTION_DAYS is 0: nothing is ever purged")
        return 0
    if args.command == "copy-db":
        if redacted(args.source) == redacted(url):
            print("refused: source and DATABASE_URL are the same database", file=sys.stderr)
            return 1
        source, target = _open(args.source, "source"), _open(url, "DATABASE_URL")
        if source is None or target is None:
            return 1
        try:
            result = copy_database(source, target)
        except TransferError as exc:
            print(f"refused: {exc}", file=sys.stderr)
            return 1
        for name, n in result.rows.items():
            print(f"  {name:<14} {n}")
        print(f"copied {result.total} row(s) from {redacted(args.source)} to {redacted(url)}")
        return 0
    db = _open(url, "DATABASE_URL")
    if db is None:
        return 1
    if args.command == "db-check" and not db.ping():
        print(f"cannot reach {redacted(url)}", file=sys.stderr)
        return 1
    try:  # SPEC B6: every command works only on a database at this build's schema version; nothing is changed
        version, customer = require_current(db, database_label(url))
    except SchemaVersionError as exc:
        print(f"refused: {exc}", file=sys.stderr)
        return 1
    if args.command == "db-check":
        print(f"connected: {redacted(url)} ({db.dialect}), schema version {version}, "
              f"customer {customer or '(not bound yet: bound at the first server start)'}")
        for name, n in table_counts(db).items():
            print(f"  {name:<14} {n}")
        return 0
    if args.command == "export-labelled":
        cases = [labelled_case(r) for r in Repository(db).latest_reports() if r.feedback_status in LABELS]
        with args.out.open("w", encoding="utf-8") as fh:
            for case in cases:
                fh.write(json.dumps(case, sort_keys=True) + "\n")
        print(f"wrote {len(cases)} labelled incident(s) to {args.out}")
        return 0
    if args.command == "purge":
        return _purge(db, Settings.from_env().retention_days, apply=args.apply)
    if args.command == "restore":
        return _restore(db, args.file)
    if args.command == "backup":
        try:
            manifest = backup(db, args.file)
        except BackupError as exc:
            print(f"refused: {exc}", file=sys.stderr)
            return 1
        print(f"backup written: {args.file} ({sum(manifest['tables'].values())} row(s), schema version "
              f"{manifest['schema_version']}, customer {manifest['customer_id'] or '(not bound)'})")
        print(f"manifest: {args.file}.manifest.json  sha256 {manifest['sha256']}")
        print("Credentials in it stay encrypted: keep SECRETS_ENCRYPTION_KEY safe and separate; the backup is "
              "useless without it, and it is never in the backup.")
        return 0
    store = SqlPrincipalStore(db)
    audit = AuditLog(SqlAuditStore(db))

    def audited(event: AuditEventType, principal_id: str, **change: object) -> None:
        audit.record(incident_id=f"auth:{principal_id}", actor="SYSTEM", event_type=event,
                     payload={"principal_id": principal_id, "by": OPERATOR_CLI, **change})

    admin = UserAdmin(store, PasswordLogin(store, SqlCredentialStore(db)),
                      lambda event, principal_id, by, actor, change: audited(event, principal_id, **change))

    if args.command == "bootstrap-admin":
        secret = _password(args.id, args.password_stdin)
        if secret is None:
            return 1
        try:
            admin.bootstrap_admin(args.id, secret)
        except PasswordPolicyError as exc:
            print(f"refused: {exc}", file=sys.stderr)
            return 1
        except UserAdminError as exc:
            print(str(exc), file=sys.stderr)
            return 1
        print(f"created {args.id} (HUMAN, ADMIN) with the password you typed; sign in on the UI")
    elif args.command == "create-principal":
        principal, token = create_principal(store, args.id, PrincipalType(args.type), _roles(args.roles))
        audited(AuditEventType.PRINCIPAL_CREATED, principal.principal_id,
                principal_type=principal.principal_type.value, roles=sorted(r.value for r in principal.roles))
        print(f"created {principal.principal_id} ({principal.principal_type.value}, "
              f"{','.join(sorted(r.value for r in principal.roles))})")
        print(f"bearer token (shown once, store it securely): {token}")
    elif args.command == "list-principals":
        for p in store.list():
            print(f"{p.principal_id}\t{p.principal_type.value}\t{','.join(sorted(r.value for r in p.roles))}")
    elif args.command in ("disable-principal", "enable-principal"):
        disabling = args.command == "disable-principal"
        try:
            (admin.disable if disabling else admin.enable)(None, args.id)
        except UserAdminError as exc:
            print(_refusal(exc), file=sys.stderr)
            return 1
        print(f"{'disabled' if disabling else 'enabled'} {args.id}")
    elif args.command == "unlock-principal":
        # SPEC Part M: whoever can run this already has server access (A8); audited, never with the password
        try:
            cleared, locked_at = PasswordLogin(store, SqlCredentialStore(db)).unlock(args.id)
        except PasswordPolicyError as exc:
            print(f"refused: {exc}", file=sys.stderr)
            return 1
        audited(AuditEventType.ACCOUNT_UNLOCKED, args.id, failures_cleared=cleared,
                locked_at=locked_at.isoformat() if locked_at else None)
        print(f"unlocked {args.id}: {cleared} failed sign-in(s) cleared"
              + (f", locked since {locked_at.isoformat()}" if locked_at else ", it was not locked")
              + "; the password is unchanged")
    elif args.command == "set-password":
        secret = _password(args.id, args.password_stdin)
        if secret is None:
            return 1
        try:
            PasswordLogin(store, SqlCredentialStore(db)).set_password(args.id, secret)
        except PasswordPolicyError as exc:
            print(f"refused: {exc}", file=sys.stderr)
            return 1
        audited(AuditEventType.PASSWORD_CHANGED, args.id, change="password set; sign-in sessions ended")
        print(f"password set for {args.id}; existing sign-in sessions were ended")
    else:
        try:
            admin.set_roles(None, args.id, _roles(args.roles))
        except UserAdminError as exc:
            print(_refusal(exc), file=sys.stderr)
            return 1
        print(f"updated roles for {args.id}")
    return 0


def _purge(db: Database, days: int, *, apply: bool) -> int:
    """SPEC Part X: lists ids and counts only, never evidence or report text."""
    result = purge(db, retention_days=days, now=utcnow(), apply=apply)
    for item in result.incidents:
        print(f"  {item.incident_id}  closed {item.closed_at.isoformat()}  evidence {item.evidence}  "
              f"reports {item.reports}  cards {item.cards}")
    if not apply:
        print(f"dry run: nothing was changed; {len(result.incidents)} incident(s) closed more than {days} days ago "
              "would be purged")
    else:
        print(f"purged {len(result.incidents)} incident(s) closed more than {days} days ago"
              + ("; RETENTION_PURGED recorded in the audit log" if result.incidents else ""))
    return 0


def _restore(db: Database, path: Path) -> int:
    from api.container import deployment_customer

    try:
        result = restore(db, path, customer_id=deployment_customer(Settings.from_env()))
    except RestoreError as exc:
        print(f"refused: {exc}", file=sys.stderr)
        return 1
    for name, n in result.rows.items():
        print(f"  {name:<14} {n}")
    print(f"restored {sum(result.rows.values())} row(s) from {path}")
    if not result.chain.valid:
        print(f"audit chain BROKEN at seq {result.chain.broken_at_seq}: {result.chain.reason}. The rows were "
              "restored as they are in the backup; investigate before using this database.", file=sys.stderr)
        return 1
    print(f"audit chain verified: {result.chain.checked} event(s)")
    return 0


def _refusal(exc: UserAdminError) -> str:
    text = str(exc)
    return text if text.startswith("refused") else f"refused: {text}"


def _password(principal_id: str, from_stdin: bool) -> str | None:
    """A password typed at a hidden prompt (twice) or read from stdin; never an argument or an environment
    variable (SPEC Part O). None when the two prompts differ."""
    if from_stdin:
        return sys.stdin.readline().rstrip("\r\n")
    secret = getpass.getpass(f"New password for {principal_id}: ")
    if getpass.getpass("Repeat password: ") != secret:
        print("passwords do not match; nothing was changed", file=sys.stderr)
        return None
    return secret


if __name__ == "__main__":
    sys.exit(main())
