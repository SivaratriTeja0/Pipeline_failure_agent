# Databricks Jobs demo: a job run the agent can repair (Phase 3)

A throwaway Databricks job with one deliberate fault, for the owner's sandbox workspace only (the workspace the
`triage_dbx_etl` demo already uses). Nothing outside schema `triage_demo` is read or written, and the agent never
touches any other job.

```
extract -> transform -> load_gold -> publish_summary
                        load_gold -> check_reachable   (run_if AT_LEAST_ONE_FAILED)
```

- `load_gold` fails while the run has never been repaired (`{{job.repair_count}}` is 0) with
  `Connection reset by peer`, raised before it writes anything. Its error carries the agent's `[triage]` marker
  (`target_write=none_confirmed failure_stage=pre_write`).
- `check_reachable` runs only after `load_gold` failed, on the same compute, and writes nothing. Its success is the
  agent's INFERRED evidence that the compute works again; the approver is asked to acknowledge that.
- An approved repair re-runs exactly `load_gold` and `publish_summary` in the same job run (`runs/repair`); with
  `repair_count` 1, `load_gold` succeeds.
- Every step overwrites only the rows of the run's own date (prefix `job_` in `triage_demo`).

## Steps, in order (each later step only with the owner's word)

1. **Workspace (owner).** Import `notebooks/triage_demo_job.py` as a notebook named `triage_demo_job` into a folder of
   your choice. In `job.json`, replace `<NOTEBOOK_FOLDER>` with that folder. Create the job: Workflows → Create job →
   the `⋮` menu → Edit as JSON (or YAML) → paste `job.json` → Save. Compute: serverless (no cluster in the JSON).
2. **Two identities (owner).** A read identity with CAN VIEW on `triage_dbx_job`, and a different write identity
   with CAN MANAGE RUN on it (and nothing more). Create one personal access token for each. Set them only as
   environment variables (`DATABRICKS_READ_TOKEN`, `DATABRICKS_WRITE_TOKEN`); never paste them into a chat.
3. **Run the job once (owner)** with Run now. Expected end state: `extract` and `transform` succeeded, `load_gold`
   failed, `publish_summary` upstream failed, `check_reachable` succeeded, the run failed. Note the job id and run id.
4. **Record the contract (read-only).** `record_contract.py <job id> <run id>` records the Jobs API answers for the
   contract tests, and, as the write identity, whether CAN MANAGE RUN may read the job's permissions. GET only.
5. **Read-only agent run.** Connect a platform → Databricks Jobs, workspace URL, the read token; import
   `triage_dbx_job`; diagnose. DRY_RUN, healing off.
6. **DRY_RUN rehearsal** (save the write token, healing on, an approver): approve; the agent records what it would
   repair and sends nothing.
7. **LIVE** only with the owner's separate word: one real repair of a new failed run, then verification.
