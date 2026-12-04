-- Tags: atomic-database, shard
-- The underlying table of a shard of a `Distributed` source of an incremental refresh cannot be protected from being
-- dropped, as it is protected when it is the source itself. A table created again in its place allocates the block
-- numbers from the beginning, so the positions of the cursor of the previous table would skip its rows. The cursor
-- records the identity of the table, and the refresh fails instead.

DROP TABLE IF EXISTS rs_mv;
DROP TABLE IF EXISTS rs_tgt;
DROP TABLE IF EXISTS rs_d;
DROP TABLE IF EXISTS rs_src;

CREATE TABLE rs_src (a UInt64) ENGINE = MergeTree ORDER BY a
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
INSERT INTO rs_src VALUES (1);

CREATE TABLE rs_d (a UInt64) ENGINE = Distributed(test_shard_localhost, currentDatabase(), rs_src);
CREATE TABLE rs_tgt (a UInt64) ENGINE = MergeTree ORDER BY a;

CREATE MATERIALIZED VIEW rs_mv REFRESH EVERY 10 YEAR SETTINGS refresh_retries = 0 APPEND INCREMENTAL TO rs_tgt EMPTY
    AS SELECT a FROM rs_d SETTINGS prefer_localhost_replica = 0;

SYSTEM REFRESH VIEW rs_mv;
SYSTEM WAIT VIEW rs_mv;
SELECT groupArraySorted(10)(a) FROM rs_tgt;

-- The same table keeps its identity: the next refresh appends only the new rows.
INSERT INTO rs_src VALUES (2);
SYSTEM REFRESH VIEW rs_mv;
SYSTEM WAIT VIEW rs_mv;
SELECT groupArraySorted(10)(a) FROM rs_tgt;

DROP TABLE rs_src SYNC;
CREATE TABLE rs_src (a UInt64) ENGINE = MergeTree ORDER BY a
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
INSERT INTO rs_src VALUES (3);

SYSTEM REFRESH VIEW rs_mv;
SYSTEM WAIT VIEW rs_mv; -- { serverError REFRESH_FAILED }
SELECT exception LIKE '%INVALID_CURSOR_LOOKUP%' FROM system.view_refreshes WHERE database = currentDatabase() AND view = 'rs_mv';
SELECT groupArraySorted(10)(a) FROM rs_tgt;

-- The same with the local shard read directly.
ALTER TABLE rs_mv MODIFY QUERY SELECT a FROM rs_d SETTINGS prefer_localhost_replica = 1;
SYSTEM REFRESH VIEW rs_mv;
SYSTEM WAIT VIEW rs_mv; -- { serverError REFRESH_FAILED }
SELECT exception LIKE '%INVALID_CURSOR_LOOKUP%' FROM system.view_refreshes WHERE database = currentDatabase() AND view = 'rs_mv';
SELECT groupArraySorted(10)(a) FROM rs_tgt;

DROP TABLE rs_mv;
DROP TABLE rs_tgt;
DROP TABLE rs_d;
DROP TABLE rs_src;
