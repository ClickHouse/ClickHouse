-- Tags: no-old-analyzer, distributed

-- A server sends `Data` and `Scalar` packets to another server, which accepts only the default
-- serialization kind there. Data read from a column stored with automatic `LowCardinality`
-- serialization has to be materialized on the way: `INSERT INTO FUNCTION remote`, `Distributed`
-- inserts (foreground and background), external tables of `GLOBAL IN`, and scalar subqueries.

SET allow_experimental_statistics = 1;
SET materialize_statistics_on_insert = 1;
SET prefer_localhost_replica = 0;

DROP TABLE IF EXISTS t_auto_lc_src;
DROP TABLE IF EXISTS t_auto_lc_dst;
DROP TABLE IF EXISTS t_auto_lc_dist;

CREATE TABLE t_auto_lc_src
(
    id UInt64,
    s String STATISTICS(uniq)
)
ENGINE = MergeTree
ORDER BY id
SETTINGS
    max_uniq_number_for_low_cardinality = 100,
    min_bytes_for_wide_part = 0;

INSERT INTO t_auto_lc_src SELECT number, 'v_' || toString(number % 10) FROM numbers(1000);

SELECT DISTINCT column, serialization_kind FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_auto_lc_src' AND active AND column = 's';

CREATE TABLE t_auto_lc_dst (id UInt64, s String) ENGINE = MergeTree ORDER BY id;
CREATE TABLE t_auto_lc_dist AS t_auto_lc_dst ENGINE = Distributed(test_shard_localhost, currentDatabase(), t_auto_lc_dst);

SELECT 'remote';
INSERT INTO FUNCTION remote('127.0.0.2', currentDatabase(), t_auto_lc_dst) SELECT * FROM t_auto_lc_src;
SELECT count(), uniqExact(s) FROM t_auto_lc_dst;

SELECT 'distributed foreground';
TRUNCATE TABLE t_auto_lc_dst;
INSERT INTO t_auto_lc_dist SELECT * FROM t_auto_lc_src SETTINGS distributed_foreground_insert = 1;
SELECT count(), uniqExact(s) FROM t_auto_lc_dst;

SELECT 'distributed background';
TRUNCATE TABLE t_auto_lc_dst;
INSERT INTO t_auto_lc_dist SELECT * FROM t_auto_lc_src SETTINGS distributed_foreground_insert = 0;
SYSTEM FLUSH DISTRIBUTED t_auto_lc_dist;
SELECT count(), uniqExact(s) FROM t_auto_lc_dst;

SELECT 'global in';
SELECT count() FROM remote('127.0.0.2', currentDatabase(), t_auto_lc_dst)
WHERE s GLOBAL IN (SELECT s FROM t_auto_lc_src WHERE id < 30);

SELECT 'scalar';
SELECT count() FROM remote('127.0.0.2', currentDatabase(), t_auto_lc_dst)
WHERE s = (SELECT s FROM t_auto_lc_src WHERE id = 3);

DROP TABLE t_auto_lc_dist;
DROP TABLE t_auto_lc_dst;
DROP TABLE t_auto_lc_src;
