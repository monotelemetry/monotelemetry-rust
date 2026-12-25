CREATE TABLE events
(
    time DateTime64(9, 'UTC'),
    name LowCardinality(String),
    source JSON CODEC(ZSTD),
    context Map(String, String),
    body JSON CODEC(ZSTD)
)
ENGINE = MergeTree
ORDER BY (name, time);
