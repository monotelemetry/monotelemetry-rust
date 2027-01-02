CREATE TABLE events (
    time TIMESTAMP NOT NULL,
    name STRING NOT NULL,
    body JSON NOT NULL,
    source JSON NOT NULL,
    context JSON NOT NULL
)
PARTITION BY DATE(time)
CLUSTER BY name
OPTIONS (description = 'One row per MonoTelemetry event');
