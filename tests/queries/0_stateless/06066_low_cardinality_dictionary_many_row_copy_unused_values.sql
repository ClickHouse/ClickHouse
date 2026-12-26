-- Copies of one row of a `LowCardinality` value (`insertManyFrom`) must not retain the whole source dictionary:
-- functions evaluated over the dictionary would otherwise see values of the rows that were not copied
-- (here `space` of the unselected key would throw `TOO_LARGE_STRING_SIZE`).

SET allow_suspicious_low_cardinality_types = 1;

DROP TABLE IF EXISTS t_join;

CREATE TABLE t_join (k LowCardinality(UInt64))
ENGINE = MergeTree ORDER BY tuple()
SETTINGS min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0;
INSERT INTO t_join SETTINGS low_cardinality_use_single_dictionary_for_part = 1
VALUES (3), (1000001);

-- A constant `ANY JOIN` replicates the selected right row with `insertManyFrom`.
SELECT length(space(k))
FROM numbers(2) AS l LEFT ANY JOIN t_join ON 1
SETTINGS max_threads = 1, use_columns_cache = 0, query_plan_join_swap_table = 'false';

DROP TABLE t_join;
