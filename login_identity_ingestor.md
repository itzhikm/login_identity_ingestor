
## login identity ingestor Service — Specification

Overview
A continuously running service implemented as a container image, written in Python.
The service:
Consumes login events from a Kafka topic
Persists the parsed events into the PostgreSQL table `login_events.identity_events`
Will commit the consumer when the service will receive a signal to shut down.
---
Kafka Consumption Strategies
Consumption behavior is selected by the `BACKFILL` environment variable.
Incremental (default — `BACKFILL=false`)
Stable `group.id = "identity_pipeline"`
`enable.auto.commit = False`
The consumer resumes from the last committed offset
`main.run` calls `consumer.commit(asynchronous=False)` after all DB writes succeed
The in-process window filter is OFF — incremental runs only see events past the last commit, so there is nothing outside the window to drop
Crash safety: a crash or DB failure between consume and commit is safe — idempotent DB writes + uncommitted offsets mean an Airflow retry replays cleanly
Backfill (`BACKFILL=true`)
Per-date `group.id = f"identity_pipeline_{date}"`
`auto.offset.reset = earliest`, no commit
Reads from the start of the retention window every run
The in-process window filter (`day_start <= event_ts < day_end`) scopes the result to the requested day
Use this to re-process a historical day without disturbing the production offset
---
Architectural Constraints
Consumer Lifecycle
The consumer outlives `consume_events`. `main.run` follows this sequence:
```
make_consumer() → consume_events() → DB writes → commit() → close()  # close() is in finally
```
> ⚠️ Do **not** push `commit` inside `consume_events` — that would commit before the DB write, defeating the at-least-once guarantee.
Stop Condition
The consumer stops after 3 consecutive empty polls (`timeout=5.0s`).  
There is no end-of-partition signal in this design — stop condition is empty polls, not EOF.
Email Ordering for Pairs
`correlator.py` does not enforce `email_a < email_b`. That normalization happens in `db.py`.  
Do not add it in two places.
`get_groups()` Contract
`get_groups()` returns only groups with `size > 1`. Singletons are filtered out — this is the contract, not a bug.
DB Connection Ownership
All DB functions own their own connection. Each function opens, uses, and closes its connection in a `finally` block.  
Do not introduce a shared connection pool without revisiting this.
SQL Safety
Parameterized queries only. Use `%s` placeholders; never f-string user input into SQL.
Database Ingestion
Parsed events are loaded into Postgres via pandas (e.g. `DataFrame.to_sql` over a SQLAlchemy connection, or chunked `executemany` against a pandas-built record list).
Writes are batched: each DB call inserts at most `INGESTION_BATCH_SIZE` rows (default `500`). Larger consume batches are split into multiple ingest batches.
The commit-after-DB-writes lifecycle still applies — `consumer.commit` runs only after **all** ingest batches have succeeded for the run.
---
Configuration
All per-run inputs are read from environment variables only (no CLI args).  
The container is driven entirely by `environment variables`. Make a Docker compose yaml file to install it on docker service.
`KAFKA_BOOTSTRAP_SERVERS`	Yes	—	Broker bootstrap
`TOPIC_NAME`	Yes	—	
`INCREMENTAL_GROUP_ID`	Yes	`identity_pipeline`	
`BACKFILL`	No	`FALSE`	Truthy values: `1`, `true`, `yes`, `y`, `t` (case-insensitive). Anything else is false.
`WORKERS`	No	`1`	Parallel consumer processes. Must be `>= 1`. With 15 partitions, values up to 15 increase consume-phase parallelism.
`KAFKA_POLL_TIMEOUT_SECONDS`	No	`1`	Per-call `consume()` timeout
`KAFKA_MAX_EMPTY_POLLS`	No	`3`	Consecutive empty batches before stop
`KAFKA_BATCH_SIZE`	No	`500`	Max messages per `consume()` call
`INGESTION_BATCH_SIZE`	No	`500`	Max rows per DB ingest batch (pandas → Postgres). Must be `>= 1`.
`POSTGRES_HOST`	Yes	—	DB connection. `db.get_connection()` fails fast if any are missing.
`POSTGRES_PORT`	Yes	—	
`POSTGRES_DB`	Yes	—	
`POSTGRES_USER`	Yes	—	
`POSTGRES_PASSWORD`	Yes	—	
---
Kafka Topic Message Structure
```json
{
  "email": "user@1",
  "ts": "2026-04-27T08:10:00",
  "ip": "10.1.1.15"
}
```
---
Database Schema
Table: `login_events.identity_events`
```sql
CREATE TABLE identity_events (
    id            SERIAL,
    event_json    VARCHAR,
    email         VARCHAR       NOT NULL,
    source_topic  VARCHAR,
    ts            TIMESTAMP     NOT NULL,
    ip            VARCHAR       NOT NULL,
    inserted_date DATE          NOT NULL DEFAULT CURRENT_DATE,
    inserted_ts   TIMESTAMP     NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (id, ts)
) PARTITION BY RANGE (ts);
```
Indexes
```sql
CREATE INDEX IF NOT EXISTS idx_login_events_ip_ts    ON login_events (ip, ts);
CREATE INDEX IF NOT EXISTS idx_login_events_email_ts ON login_events (email, ts);
CREATE INDEX IF NOT EXISTS idx_login_events_inserted ON login_events (inserted_date);
```