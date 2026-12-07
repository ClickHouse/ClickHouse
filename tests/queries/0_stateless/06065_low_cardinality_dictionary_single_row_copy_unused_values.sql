-- A single-row copy of a `LowCardinality` value must not retain the whole source dictionary:
-- functions evaluated over the dictionary would otherwise see values of the rows that were not copied
-- (here `space` of the excluded key would throw `TOO_LARGE_STRING_SIZE`).

SET allow_suspicious_low_cardinality_types = 1;

DROP TABLE IF EXISTS t_in_order;
DROP TABLE IF EXISTS t_ttl_args;

-- In-order aggregation copies the keys of the result row by row.
CREATE TABLE t_in_order (id UInt64, k LowCardinality(UInt64), v UInt64)
ENGINE = MergeTree ORDER BY k
SETTINGS min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0;
INSERT INTO t_in_order SETTINGS low_cardinality_use_single_dictionary_for_part = 1
VALUES (1, 3, 1), (2, 1000001, 2);
SELECT length(space(k)), sum(v) FROM t_in_order WHERE id = 1 GROUP BY k
SETTINGS max_threads = 1, optimize_aggregation_in_order = 1, max_rows_to_group_by = 0, use_columns_cache = 0;

-- `TTL GROUP BY` copies the expired rows one by one and evaluates the aggregate arguments over them.
CREATE TABLE t_ttl_args (k LowCardinality(UInt64), ts DateTime, x UInt64)
ENGINE = MergeTree ORDER BY (k, ts)
SETTINGS min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0;
INSERT INTO t_ttl_args SETTINGS low_cardinality_use_single_dictionary_for_part = 1
VALUES (3, '2000-01-01 00:00:00', 1), (3, '2000-01-02 00:00:00', 2), (1000001, '2100-01-01 00:00:00', 2);
ALTER TABLE t_ttl_args MODIFY TTL ts GROUP BY k SET x = sum(length(space(k))) + sum(x) SETTINGS mutations_sync = 2;
SELECT k, x FROM t_ttl_args ORDER BY k;

DROP TABLE t_in_order;
DROP TABLE t_ttl_args;
