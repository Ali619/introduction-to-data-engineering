CREATE TABLE IF NOT EXISTS raw_events (
    id BIGSERIAL PRIMARY KEY,
    topic TEXT NOT NULL,
    event_key TEXT,
    event_id UUID NOT NULL,
    event_type TEXT NOT NULL,
    event_ts TIMESTAMPTZ NOT NULL,
    payload JSONB NOT NULL,
    inserted_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_raw_events_topic_ts ON raw_events(topic, event_ts);
CREATE UNIQUE INDEX IF NOT EXISTS uq_raw_events_event_id ON raw_events(event_id);

CREATE TABLE IF NOT EXISTS ingestion_errors (
    id BIGSERIAL PRIMARY KEY,
    topic TEXT,
    error_message TEXT NOT NULL,
    raw_payload TEXT,
    inserted_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
