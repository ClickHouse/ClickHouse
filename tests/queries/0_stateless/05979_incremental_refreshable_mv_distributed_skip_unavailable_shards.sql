-- Tags: atomic-database, shard
-- An incremental refresh from a `Distributed` table needs the cursor of every shard. A shard skipped because of
-- `skip_unavailable_shards` would not report it, and the refresh would commit a result without the rows of this shard,
-- so the refresh fails instead.

DROP TABLE IF EXISTS sus_mv;
DROP TABLE IF EXISTS sus_tgt;
DROP TABLE IF EXISTS sus_d;
DROP TABLE IF EXISTS sus_src;

CREATE TABLE sus_src (k UInt64) ENGINE = MergeTree ORDER BY k
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
CREATE TABLE sus_d (k UInt64) ENGINE = Distributed(test_unavailable_shard, currentDatabase(), sus_src);
CREATE TABLE sus_tgt (k UInt64) ENGINE = MergeTree ORDER BY k;

INSERT INTO sus_src SELECT number FROM numbers(10);

-- An ordinary query skips the unavailable shard.
SELECT count() FROM sus_d SETTINGS skip_unavailable_shards = 1;

CREATE MATERIALIZED VIEW sus_mv REFRESH EVERY 10 YEAR SETTINGS refresh_retries = 0 APPEND INCREMENTAL TO sus_tgt EMPTY
    AS SELECT k FROM sus_d SETTINGS skip_unavailable_shards = 1;

SYSTEM REFRESH VIEW sus_mv;
SYSTEM WAIT VIEW sus_mv; -- { serverError REFRESH_FAILED }
SELECT count() FROM sus_tgt;

DROP TABLE sus_mv;
DROP TABLE sus_tgt;
DROP TABLE sus_d;
DROP TABLE sus_src;
