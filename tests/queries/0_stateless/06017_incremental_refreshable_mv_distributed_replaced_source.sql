-- Tags: atomic-database, shard
-- The underlying table of a shard of a `Distributed` source of an incremental refresh cannot be protected from being
-- dropped, as it is protected when it is the source itself. A table created again in its place allocates the block
-- numbers from the beginning, so the positions of the cursor of the previous table would skip its rows. The cursor
-- records the identity of the table, and the refresh fails instead.

DROP TABLE IF EXISTS rs_mv_remote;
DROP TABLE IF EXISTS rs_mv_local;
DROP TABLE IF EXISTS rs_tgt_remote;
DROP TABLE IF EXISTS rs_tgt_local;
DROP TABLE IF EXISTS rs_d;
DROP TABLE IF EXISTS rs_src;

CREATE TABLE rs_src (a UInt64) ENGINE = MergeTree ORDER BY a
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
INSERT INTO rs_src VALUES (1);

CREATE TABLE rs_d (a UInt64) ENGINE = Distributed(test_shard_localhost, currentDatabase(), rs_src);
CREATE TABLE rs_tgt_remote (a UInt64) ENGINE = MergeTree ORDER BY a;
CREATE TABLE rs_tgt_local (a UInt64) ENGINE = MergeTree ORDER BY a;

-- The shard is read through a connection, and directly.
CREATE MATERIALIZED VIEW rs_mv_remote REFRESH EVERY 10 YEAR SETTINGS refresh_retries = 0 APPEND INCREMENTAL TO rs_tgt_remote EMPTY
    AS SELECT a FROM rs_d SETTINGS prefer_localhost_replica = 0;
CREATE MATERIALIZED VIEW rs_mv_local REFRESH EVERY 10 YEAR SETTINGS refresh_retries = 0 APPEND INCREMENTAL TO rs_tgt_local EMPTY
    AS SELECT a FROM rs_d SETTINGS prefer_localhost_replica = 1;

SYSTEM REFRESH VIEW rs_mv_remote;
SYSTEM WAIT VIEW rs_mv_remote;
SYSTEM REFRESH VIEW rs_mv_local;
SYSTEM WAIT VIEW rs_mv_local;
SELECT groupArraySorted(10)(a) FROM rs_tgt_remote;
SELECT groupArraySorted(10)(a) FROM rs_tgt_local;

-- The same table keeps its identity: the next refresh appends only the new rows.
INSERT INTO rs_src VALUES (2);
SYSTEM REFRESH VIEW rs_mv_remote;
SYSTEM WAIT VIEW rs_mv_remote;
SYSTEM REFRESH VIEW rs_mv_local;
SYSTEM WAIT VIEW rs_mv_local;
SELECT groupArraySorted(10)(a) FROM rs_tgt_remote;
SELECT groupArraySorted(10)(a) FROM rs_tgt_local;

DROP TABLE rs_src SYNC;
CREATE TABLE rs_src (a UInt64) ENGINE = MergeTree ORDER BY a
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
INSERT INTO rs_src VALUES (3);

SYSTEM REFRESH VIEW rs_mv_remote;
SYSTEM WAIT VIEW rs_mv_remote; -- { serverError REFRESH_FAILED }
SYSTEM REFRESH VIEW rs_mv_local;
SYSTEM WAIT VIEW rs_mv_local; -- { serverError REFRESH_FAILED }
SELECT view, exception LIKE '%was reported by another table%' FROM system.view_refreshes
WHERE database = currentDatabase() ORDER BY view;
SELECT groupArraySorted(10)(a) FROM rs_tgt_remote;
SELECT groupArraySorted(10)(a) FROM rs_tgt_local;

DROP TABLE rs_mv_remote;
DROP TABLE rs_mv_local;
DROP TABLE rs_tgt_remote;
DROP TABLE rs_tgt_local;
DROP TABLE rs_d;
DROP TABLE rs_src;
