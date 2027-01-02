CREATE TABLE events (
    time TIMESTAMP_NTZ(9) NOT NULL,
    name VARCHAR NOT NULL,
    body VARIANT NOT NULL,
    source VARIANT NOT NULL,
    context VARIANT NOT NULL
)
COMMENT = 'One row per MonoTelemetry event';
