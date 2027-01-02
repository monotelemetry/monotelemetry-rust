CREATE TABLE events (
    time TIMESTAMPTZ NOT NULL,
    name TEXT NOT NULL,
    body JSONB NOT NULL,
    source JSONB NOT NULL,
    context JSONB NOT NULL
);

CREATE INDEX ON events USING BRIN (time)
    WITH (
        pages_per_range = 32,
        autosummarize = on
    );
CREATE INDEX ON events
    USING GIN (context jsonb_path_ops);

COMMENT ON TABLE events IS 'One row per MonoTelemetry event';
