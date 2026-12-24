CREATE TABLE events
(
    time DateTime64(9, 'UTC'),
    name LowCardinality(String),
    source Map(String, String),
    context Map(String, String),
    body String CODEC(ZSTD)
)
ENGINE = MergeTree
ORDER BY (name, time);
