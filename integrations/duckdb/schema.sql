CREATE TABLE events (
    time TIMESTAMP_NS NOT NULL,
    name VARCHAR NOT NULL,
    body VARIANT NOT NULL,
    source VARIANT NOT NULL,
    context MAP(VARCHAR, VARCHAR) NOT NULL
);

COMMENT ON TABLE events IS 'One row per MonoTelemetry event';
