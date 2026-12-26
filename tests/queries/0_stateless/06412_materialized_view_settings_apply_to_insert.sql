-- The `SETTINGS` of a materialized view's query also apply to the write into its target table.

DROP TABLE IF EXISTS mv_limited;
DROP TABLE IF EXISTS mv_unlimited;
DROP TABLE IF EXISTS mv_child;
DROP TABLE IF EXISTS mv_dedup;
DROP TABLE IF EXISTS mv_other;
DROP TABLE IF EXISTS src;
DROP TABLE IF EXISTS dst_limited;
DROP TABLE IF EXISTS dst_unlimited;
DROP TABLE IF EXISTS dst_child;
DROP TABLE IF EXISTS dst_distributed;
DROP TABLE IF EXISTS dst_alias;
DROP TABLE IF EXISTS dst_dedup;
DROP TABLE IF EXISTS dst_other;

SELECT 'a limit in the view applies to its write';
CREATE TABLE src (x UInt64, p UInt8) ENGINE = MergeTree ORDER BY x;
CREATE TABLE dst_limited (x UInt64, p UInt8) ENGINE = MergeTree PARTITION BY p ORDER BY x;
CREATE MATERIALIZED VIEW mv_limited TO dst_limited AS SELECT x, p FROM src SETTINGS max_partitions_per_insert_block = 2;

INSERT INTO src SELECT number, number % 5 FROM numbers(10); -- { serverError TOO_MANY_PARTS }
SELECT count() FROM dst_limited;

SELECT 'the old behavior';
INSERT INTO src SETTINGS materialized_views_apply_settings_to_insert = 0 SELECT number, number % 5 FROM numbers(10);
SELECT count() FROM dst_limited;
INSERT INTO src SETTINGS compatibility = '26.12' SELECT number, number % 5 FROM numbers(10, 10);
SELECT count() FROM dst_limited;

DROP TABLE mv_limited;
TRUNCATE TABLE src;
DROP TABLE dst_limited;

SELECT 'only the write of that view is affected';
CREATE TABLE dst_limited (x UInt64, p UInt8) ENGINE = MergeTree ORDER BY x;
CREATE TABLE dst_unlimited (x UInt64, p UInt8) ENGINE = MergeTree PARTITION BY p ORDER BY x;
CREATE TABLE dst_child (x UInt64, p UInt8) ENGINE = MergeTree PARTITION BY p ORDER BY x;
CREATE MATERIALIZED VIEW mv_limited TO dst_limited AS SELECT x, p FROM src SETTINGS max_partitions_per_insert_block = 2;
CREATE MATERIALIZED VIEW mv_unlimited TO dst_unlimited AS SELECT x, p FROM src;
CREATE MATERIALIZED VIEW mv_child TO dst_child AS SELECT x, p FROM dst_limited;

INSERT INTO src SELECT number, number % 5 FROM numbers(10);
SELECT (SELECT count() FROM dst_limited), (SELECT count() FROM dst_unlimited), (SELECT count() FROM dst_child);

DROP TABLE mv_child;
DROP TABLE mv_unlimited;
DROP TABLE mv_limited;
DROP TABLE dst_child;
DROP TABLE dst_unlimited;
DROP TABLE dst_limited;
DROP TABLE src;

SELECT 'the view wins over the INSERT, but not for the source table';
CREATE TABLE src (x UInt64) ENGINE = ReplacingMergeTree ORDER BY x;
CREATE TABLE dst_limited (x UInt64) ENGINE = ReplacingMergeTree ORDER BY x;
SYSTEM STOP MERGES dst_limited;
CREATE MATERIALIZED VIEW mv_limited TO dst_limited AS SELECT x FROM src SETTINGS optimize_on_insert = 0;
INSERT INTO src SETTINGS optimize_on_insert = 1 VALUES (1), (1), (1);
SELECT (SELECT count() FROM src), (SELECT count() FROM dst_limited);

DROP TABLE mv_limited;
DROP TABLE dst_limited;
DROP TABLE src;

SELECT 'a view can turn deduplication off, also for the views below it';
SET async_insert = 0, deduplicate_insert = 'enable', deduplicate_blocks_in_dependent_materialized_views = 1, distributed_foreground_insert = 1;
CREATE TABLE src (x UInt64) ENGINE = MergeTree ORDER BY x;
CREATE TABLE dst_dedup (x UInt64) ENGINE = MergeTree ORDER BY x SETTINGS non_replicated_deduplication_window = 100;
CREATE TABLE dst_child (x UInt64) ENGINE = MergeTree ORDER BY x SETTINGS non_replicated_deduplication_window = 100;
CREATE MATERIALIZED VIEW mv_child TO dst_child AS SELECT x FROM dst_dedup;
CREATE TABLE dst_other (x UInt64) ENGINE = MergeTree ORDER BY x SETTINGS non_replicated_deduplication_window = 100;
CREATE MATERIALIZED VIEW mv_other TO dst_other AS SELECT x FROM src;

CREATE MATERIALIZED VIEW mv_dedup TO dst_dedup AS SELECT x FROM src SETTINGS deduplicate_blocks_in_dependent_materialized_views = 0;
INSERT INTO src VALUES (1);
INSERT INTO src VALUES (1);
SELECT (SELECT count() FROM src), (SELECT count() FROM dst_other), (SELECT count() FROM dst_dedup), (SELECT count() FROM dst_child);
DROP TABLE mv_dedup;
TRUNCATE TABLE src;
TRUNCATE TABLE dst_dedup;
TRUNCATE TABLE dst_child;

-- `Alias` and `Distributed` run an `INSERT` of their own, which reads the settings again.
CREATE TABLE dst_alias ENGINE = Alias('dst_dedup');
CREATE MATERIALIZED VIEW mv_dedup TO dst_alias AS SELECT x FROM src SETTINGS deduplicate_insert = 'disable';
INSERT INTO src VALUES (2);
INSERT INTO src VALUES (2);
SELECT (SELECT count() FROM src), (SELECT count() FROM dst_dedup), (SELECT count() FROM dst_child);
DROP TABLE mv_dedup;
TRUNCATE TABLE src;
TRUNCATE TABLE dst_dedup;
TRUNCATE TABLE dst_child;

SELECT 'the deduplication token follows the INSERT';
CREATE TABLE dst_distributed (x UInt64) ENGINE = Distributed(test_shard_localhost, currentDatabase(), dst_dedup);
CREATE MATERIALIZED VIEW mv_dedup TO dst_distributed AS SELECT x FROM src SETTINGS insert_deduplication_token = 'the same for every INSERT';
INSERT INTO src VALUES (3);
INSERT INTO src VALUES (4);
SELECT (SELECT count() FROM src), (SELECT count() FROM dst_dedup), (SELECT count() FROM dst_child);

DROP TABLE mv_dedup;
DROP TABLE mv_other;
DROP TABLE mv_child;
DROP TABLE dst_other;
DROP TABLE dst_distributed;
DROP TABLE dst_alias;
DROP TABLE dst_child;
DROP TABLE dst_dedup;
DROP TABLE src;
