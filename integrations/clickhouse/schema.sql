CREATE TABLE events
(
    time DateTime64(9, 'UTC'),
    name LowCardinality(String),
    body JSON CODEC(ZSTD),
    source JSON CODEC(ZSTD),
    context Map(String, String)
)
ENGINE = MergeTree
ORDER BY (name, time);
