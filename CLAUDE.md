# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Repository state

This repo currently contains **only a specification** (`login_identity_ingestor.md`) — no Python source, tests, `Dockerfile`, `docker-compose.yaml`, or build tooling exist yet. The spec is the source of truth for the planned service: a containerized Python process that consumes login events from Kafka and writes them to Postgres (`login_events.identity_events`). Read it before making design decisions.

Per the spec, deployment is via a **`docker-compose.yaml`** that needs to be authored — env vars drive the container; there are no CLI args.

## Architecture (per spec)

Two consumption modes are selected by the `BACKFILL` env var:

- **Incremental** (`BACKFILL=false`, default): **continuous service**. Stable `group.id=identity_pipeline`, `enable.auto.commit=False`, resumes from last committed offset. Loops `consume_batch → parse → DataFrame → insert_events → commit` until `SIGINT`/`SIGTERM` sets the stop event. Empty polls just continue (no exit). The in-process window filter is **OFF** — incremental runs only see events past the last commit, so there is nothing to drop.
- **Backfill** (`BACKFILL=true`): **one-shot drain**. Per-date `group.id=identity_pipeline_{date}`, `auto.offset.reset=earliest`, **no commit**. Drains until `KAFKA_MAX_EMPTY_POLLS` consecutive empty polls (the only mode that uses this exit signal), then writes the whole DataFrame and exits. The in-process window filter `day_start <= event_ts < day_end` scopes the run to the requested day. Use this to re-process a historical day without disturbing the production offset.

## Load-bearing invariants — do not violate

These are explicit rules from the spec that preserve at-least-once delivery, idempotency, and SQL safety. Don't "clean them up":

1. **Consumer lifecycle is fixed**, mode-dependent (with `consumer.close()` always in `finally`):
   - **Incremental**: per-batch — `consume_batch() → DB write → consumer.commit()` inside the loop. The commit boundary is one poll batch. **Never** commit before the DB write completes — a crash between insert and commit must be safe to retry (idempotent DB writes + uncommitted offsets).
   - **Backfill**: one-shot — `drain() → DB write → close()`. **No commit at all** (the per-date group ID is throwaway).
2. **Email-pair normalization happens in `db.py` only.** `correlator.py` does **not** enforce `email_a < email_b`. Don't duplicate the normalization in two places.
3. **`get_groups()` returns only groups with `size > 1`.** Singletons are filtered out by contract — this is not a bug.
4. **DB connection ownership**: every DB function opens, uses, and closes its own connection in `finally`. Do **not** introduce a shared pool without revisiting this design.
5. **SQL safety**: parameterized queries with `%s` placeholders only. Never f-string user input into SQL.
6. **DB ingestion uses pandas, chunked.** Build a `DataFrame` from the parsed events of one Kafka poll batch and write it in chunks of at most `INGESTION_BATCH_SIZE` (default 500). All ingestion chunks for the current poll batch must succeed (one Postgres txn) before `consumer.commit()` is called. The Kafka commit point is one **poll batch**, not one ingestion chunk.

## Configuration (env vars)

Required: `KAFKA_BOOTSTRAP_SERVERS`, `TOPIC_NAME`, `INCREMENTAL_GROUP_ID`, `POSTGRES_{HOST,PORT,DB,USER,PASSWORD}`. `db.get_connection()` must fail fast if any Postgres var is missing.

Optional with defaults: `BACKFILL=FALSE`, `WORKERS=1` (>=1; up to the partition count of 15 increases consume-phase parallelism), `KAFKA_POLL_TIMEOUT_SECONDS=1`, `KAFKA_MAX_EMPTY_POLLS=3`, `KAFKA_BATCH_SIZE=500`, `INGESTION_BATCH_SIZE=500` (rows per pandas → Postgres ingest batch; >=1).

`BACKFILL` truthy values: `1`, `true`, `yes`, `y`, `t` (case-insensitive); everything else is false.

## Data shapes

Kafka message:
```json
{ "email": "user@1", "ts": "2026-04-27T08:10:00", "ip": "10.1.1.15" }
```

Target table `login_events.identity_events` is `PARTITION BY RANGE (ts)` with PK `(id, ts)`. Full schema and three indexes (`(ip, ts)`, `(email, ts)`, `(inserted_date)`) are in the spec.

## Build / test commands

None yet — no `pyproject.toml`, `requirements.txt`, `Dockerfile`, or test layout exist. Update this section when those land.

## Notes

- `.gitignore` is an AL/Dynamics 365 template (leftover from project init) and is not meaningful for this Python service — replace it with a Python `.gitignore` when you start adding code.
- `.idea/` is PyCharm config; ignore for code reasoning.
- `.agents/skills/` and `skills-lock.json` are user-installed skills (`grill-me`, `grill-with-docs`, `tdd`, `triage`, `write-a-skill` from `mattpocock/skills`) — not service code.