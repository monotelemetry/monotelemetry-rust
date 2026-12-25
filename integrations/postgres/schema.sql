CREATE TABLE events (
    time TIMESTAMPTZ NOT NULL,
    name TEXT NOT NULL,
    body JSONB NOT NULL,
    source JSONB NOT NULL,
    context JSONB NOT NULL
);
