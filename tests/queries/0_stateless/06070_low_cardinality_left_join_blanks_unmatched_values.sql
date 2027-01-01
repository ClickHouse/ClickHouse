-- The right key of `LEFT ANY JOIN` is filled with blanks for the unmatched rows before the matched ones are copied.
-- It must not adopt the shared dictionary of the left key, otherwise functions evaluated over the dictionary of the
-- right key would see the unmatched left keys (here `space(1000001)` throws `TOO_LARGE_STRING_SIZE`).

SET allow_suspicious_low_cardinality_types = 1;

DROP TABLE IF EXISTS t_lc_join_blanks_l;
DROP TABLE IF EXISTS t_lc_join_blanks_r;

CREATE TABLE t_lc_join_blanks_l (id UInt64, k LowCardinality(UInt64))
ENGINE = MergeTree ORDER BY id
SETTINGS min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0;

INSERT INTO t_lc_join_blanks_l SETTINGS low_cardinality_use_single_dictionary_for_part = 1
SELECT number, if(number < 64, 1000001, 3) FROM numbers(128);

CREATE TABLE t_lc_join_blanks_r (k LowCardinality(UInt64)) ENGINE = Memory;
INSERT INTO t_lc_join_blanks_r VALUES (3);

SELECT k, len, count()
FROM
(
    SELECT r.k AS k, length(space(r.k)) AS len
    FROM t_lc_join_blanks_l AS l LEFT ANY JOIN t_lc_join_blanks_r AS r ON l.k = r.k
)
GROUP BY k, len
ORDER BY k
SETTINGS max_threads = 1, use_columns_cache = 0, join_algorithm = 'hash',
    query_plan_join_swap_table = 'false', join_use_nulls = 0, max_block_size = 128;

DROP TABLE t_lc_join_blanks_l;
DROP TABLE t_lc_join_blanks_r;
