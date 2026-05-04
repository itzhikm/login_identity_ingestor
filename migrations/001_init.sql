CREATE SCHEMA IF NOT EXISTS login_events;

CREATE TABLE IF NOT EXISTS login_events.identity_events (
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

CREATE TABLE IF NOT EXISTS login_events.identity_events_default
    PARTITION OF login_events.identity_events DEFAULT;

CREATE INDEX IF NOT EXISTS idx_login_events_ip_ts    ON login_events.identity_events (ip, ts);
CREATE INDEX IF NOT EXISTS idx_login_events_email_ts ON login_events.identity_events (email, ts);
CREATE INDEX IF NOT EXISTS idx_login_events_inserted ON login_events.identity_events (inserted_date);
