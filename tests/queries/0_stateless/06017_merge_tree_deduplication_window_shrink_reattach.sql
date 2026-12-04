-- Tags: no-replicated-database, no-async-insert
-- no-replicated-database: Unsupported type of ALTER query
-- no-async-insert: async inserts compute deduplication block ids differently

-- Block ids evicted by a smaller `non_replicated_deduplication_window` must not come back after ATTACH.

DROP TABLE IF EXISTS t_dedup_window_zero;
DROP TABLE IF EXISTS t_dedup_window_shrink;

CREATE TABLE t_dedup_window_zero (x UInt64) ENGINE = MergeTree ORDER BY x
SETTINGS non_replicated_deduplication_window = 6;

INSERT INTO t_dedup_window_zero VALUES (42);

ALTER TABLE t_dedup_window_zero MODIFY SETTING non_replicated_deduplication_window = 0;
ALTER TABLE t_dedup_window_zero MODIFY SETTING non_replicated_deduplication_window = 6;

DETACH TABLE t_dedup_window_zero;
ATTACH TABLE t_dedup_window_zero;

INSERT INTO t_dedup_window_zero VALUES (42); -- not deduplicated
INSERT INTO t_dedup_window_zero VALUES (42); -- deduplicated

SELECT 'zero', count() FROM t_dedup_window_zero;

CREATE TABLE t_dedup_window_shrink (x UInt64) ENGINE = MergeTree ORDER BY x
SETTINGS non_replicated_deduplication_window = 6;

INSERT INTO t_dedup_window_shrink VALUES (1);
INSERT INTO t_dedup_window_shrink VALUES (2);
INSERT INTO t_dedup_window_shrink VALUES (3);

ALTER TABLE t_dedup_window_shrink MODIFY SETTING non_replicated_deduplication_window = 2;
ALTER TABLE t_dedup_window_shrink MODIFY SETTING non_replicated_deduplication_window = 6;

DETACH TABLE t_dedup_window_shrink;
ATTACH TABLE t_dedup_window_shrink;

INSERT INTO t_dedup_window_shrink VALUES (1); -- not deduplicated
INSERT INTO t_dedup_window_shrink VALUES (2); -- deduplicated
INSERT INTO t_dedup_window_shrink VALUES (3); -- deduplicated

SELECT 'shrink', x, count() FROM t_dedup_window_shrink GROUP BY x ORDER BY x;

DROP TABLE t_dedup_window_zero;
DROP TABLE t_dedup_window_shrink;
