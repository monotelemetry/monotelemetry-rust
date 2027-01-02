CREATE TABLE events
(
    time DateTime64(9, 'UTC')
        CODEC(Delta(8), ZSTD(1)),
    name LowCardinality(String),
    body JSON CODEC(ZSTD),
    source JSON CODEC(ZSTD),
    context Map(String, String) CODEC(ZSTD(1)),
    INDEX context_values mapValues(context)
        TYPE bloom_filter(0.01) GRANULARITY 1
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(time)
ORDER BY time
COMMENT 'One row per MonoTelemetry event';
