-- Disable force_primary_key_reverse_order: Tests TTL behavior dependent on ORDER BY
SET force_primary_key_reverse_order = 0;

SET merge_tree_read_split_ranges_into_intersecting_and_non_intersecting_injection_probability = 0.0;

DROP TABLE IF EXISTS ttl_group_by_bug;

CREATE TABLE ttl_group_by_bug
(key UInt32, ts DateTime, value UInt32, min_value UInt32 default value, max_value UInt32 default value)
ENGINE = MergeTree()
ORDER BY (key, toStartOfInterval(ts, toIntervalMinute(3)), ts)
TTL ts + INTERVAL 5 MINUTE GROUP BY key, toStartOfInterval(ts, toIntervalMinute(3))
SET value = sum(value), min_value = min(min_value), max_value = max(max_value),  ts=min(toStartOfInterval(ts, toIntervalMinute(3)));

INSERT INTO ttl_group_by_bug(key, ts, value) SELECT number%5 as key, now() - interval 10 minute + number, 0 FROM numbers(1000);

OPTIMIZE TABLE ttl_group_by_bug FINAL;

SELECT *
FROM
(
    SELECT
        _part,
        rowNumberInAllBlocks(),
        (key, toStartOfInterval(ts, toIntervalMinute(3)), ts) AS cur,
        lagInFrame((key, toStartOfInterval(ts, toIntervalMinute(3)), ts), 1) OVER () AS prev,
        1
    FROM ttl_group_by_bug
)
WHERE cur < prev
LIMIT 2
-- The rows are compared in the order they are stored in the part, which only a single stream on a single replica
-- reads them in: with parallel replicas and a small `index_granularity` the granules come from several replicas.
SETTINGS max_threads = 1, enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

DROP TABLE IF EXISTS ttl_group_by_bug;
