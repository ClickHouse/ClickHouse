-- `basic` statistics of a `LowCardinality(String)` column must not expand the column of the block on insert.

SET allow_statistics = 1;

DROP TABLE IF EXISTS t_lc_src;
DROP TABLE IF EXISTS t_lc_dst;

CREATE TABLE t_lc_src (id UInt64, v LowCardinality(String)) ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_lc_src SELECT number, toLowCardinality(materialize(repeat('x', 262144))) FROM numbers(512)
SETTINGS materialize_statistics_on_insert = 0;

CREATE TABLE t_lc_dst (id UInt64, v LowCardinality(String) STATISTICS(basic)) ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_lc_dst SELECT * FROM t_lc_src
SETTINGS max_threads = 1, max_insert_threads = 1, max_memory_usage = 30000000, materialize_statistics_on_insert = 1;

SELECT count(), sum(length(v)) FROM t_lc_dst;

DROP TABLE t_lc_src;
DROP TABLE t_lc_dst;
