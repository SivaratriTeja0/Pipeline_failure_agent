# New-user test (Stage 2, item 10)

The question: can someone who has never seen the SPEC or this project connect their Airflow, diagnose a failure and
heal it once, using only the UI and the README?

## Who and how long

- **Participant:** one person who knows Airflow but has not seen this project, its SPEC or its demos.
- **Observer:** one person who watches and writes down what happens, and helps only when asked twice or when the
  participant has been stuck for 5 minutes (each help is recorded).
- **Time:** about 60 minutes, plus 10 minutes of questions afterwards.

## Setup (the observer, before the participant arrives)

1. A local throwaway Airflow 2.10.5 with the ETL kit's DAGs (`demo/live_test/etl/`), started and torn down by
   `python -m demo.live_test.run_etl_live --interactive` (it prints the addresses and waits).
2. The agent in LIVE mode from that kit: token sign-in, MOCK model, an empty database.
3. Three accounts, created by the observer as the operator: the participant as **ENGINEER and ADMIN**, a second
   **APPROVER** account the participant may use when asked to approve, and nothing else. Each gets a one-time
   password on paper.
4. The read and write Airflow accounts' `env:` names (`KIT_READ_*`, `KIT_WRITE_*`) on a card, as an Airflow admin
   would hand them over. Nothing else is written down.

## The tasks (read aloud, one at a time; say nothing about how)

1. Sign in.
2. Connect the agent to this Airflow (the card has the account names).
3. Make the agent watch `sales_daily_etl`, `customer_dim_refresh` and `inventory_snapshot`.
4. One of them failed this morning. Find out why.
5. For the pipeline whose failure can be fixed by running it again, get the agent to fix it, so it ends healthy.
6. For the other two, say what you would do next, from what the agent shows.
7. Find out what "rerun safety: UNKNOWN" means (if it appears) or what "SAFE_WITH_CONDITIONS" means.

## Observation sheet (one row per task)

| Task | Done without help? | Time | Where they hesitated | Words they did not understand | Help given (what, when) | What they expected instead |
|---|---|---|---|---|---|---|
| 1 Sign in | | | | | | |
| 2 Connect | | | | | | |
| 3 Import | | | | | | |
| 4 Diagnose | | | | | | |
| 5 Heal once | | | | | | |
| 6 Manual fixes | | | | | | |
| 7 A term | | | | | | |

## Questions afterwards

1. What do you think the agent did to your Airflow? What would it never do?
2. Who had to agree before anything changed in Airflow?
3. Was anything on screen wrong, unclear or alarming?
4. Would you trust it on a real Airflow? What would you need first?

## Pass criteria

- Tasks 2 to 5 done with at most one help each, and the participant can answer questions 1 and 2 correctly.
- Every hesitation, unknown word and help becomes a numbered finding (P0-P2) in a results section added below,
  with the fix proposed; nothing is fixed during the test.
