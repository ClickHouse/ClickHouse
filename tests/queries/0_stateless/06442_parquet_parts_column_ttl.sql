-- Tags: no-fasttest
-- Tag no-fasttest: Depends on Parquet

-- A `Parquet` part keeps even a fully expired column in `data.parquet`.
-- Check the per-row defaults and the surviving value after reloading the part.
SET allow_experimental_parquet_parts = 1;

DROP TABLE IF EXISTS t_parquet_ttl;
CREATE TABLE t_parquet_ttl
(
    k UInt32,
    ts DateTime,
    a UInt32 DEFAULT k + 10 TTL ts + INTERVAL 1 DAY,
    b String DEFAULT toString(k) TTL ts + INTERVAL 10 DAY
)
ENGINE = MergeTree ORDER BY k
SETTINGS min_rows_for_parquet_part = 1, max_number_of_merges_with_ttl_in_pool = 0;

INSERT INTO t_parquet_ttl VALUES (1, now() - INTERVAL 5 DAY, 100, 'keep'), (2, now() - INTERVAL 20 DAY, 200, 'expire');
OPTIMIZE TABLE t_parquet_ttl FINAL;
DETACH TABLE t_parquet_ttl;
ATTACH TABLE t_parquet_ttl;

SELECT part_type, column FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_parquet_ttl' AND active AND column IN ('a', 'b')
ORDER BY column;
SELECT k, a, b FROM t_parquet_ttl ORDER BY k;

DROP TABLE t_parquet_ttl;
