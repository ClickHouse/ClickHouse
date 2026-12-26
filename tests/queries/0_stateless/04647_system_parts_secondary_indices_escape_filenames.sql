-- Tests that system.parts.secondary_indices_materialized finds the files of an index
-- whose name needs escaping in a file name (`escape_index_filenames` is on by default).

DROP TABLE IF EXISTS t_secondary_indices_escape;

CREATE TABLE t_secondary_indices_escape
(
    a UInt64,
    INDEX `idx_ESPAÑA` a TYPE minmax GRANULARITY 1,
    INDEX `idx a/b` a TYPE minmax GRANULARITY 1
)
ENGINE = MergeTree ORDER BY a
SETTINGS min_bytes_for_wide_part = 0, add_minmax_index_for_numeric_columns = 0;

INSERT INTO t_secondary_indices_escape SELECT number FROM numbers(100)
SETTINGS materialize_skip_indexes_on_insert = 1;

SELECT DISTINCT arraySort(secondary_indices_materialized)
FROM system.parts
WHERE database = currentDatabase() AND table = 't_secondary_indices_escape' AND active;

DROP TABLE t_secondary_indices_escape;
