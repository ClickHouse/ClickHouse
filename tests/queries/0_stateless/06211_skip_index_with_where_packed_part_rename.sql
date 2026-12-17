-- A rename of the condition column of a partial index leaves its marker for the old condition. A part in packed
-- storage cannot hardlink the files of such an index, so a mutation of it rebuilds the index instead.

SET allow_experimental_partial_skip_indexes = 1;
SET use_query_condition_cache = 0;
SET use_statistics_for_part_pruning = 0;

DROP TABLE IF EXISTS t_partial_packed;

CREATE TABLE t_partial_packed (id UInt64, p UInt8, INDEX i id TYPE minmax WHERE p = 1)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS min_bytes_for_wide_part = 0, packed_skip_index_max_bytes = 0, min_bytes_for_full_part_storage = '1G';

INSERT INTO t_partial_packed VALUES (1, 0);
SELECT part_storage_type FROM system.parts WHERE database = currentDatabase() AND table = 't_partial_packed' AND active;

ALTER TABLE t_partial_packed RENAME COLUMN p TO pp SETTINGS mutations_sync = 2;
ALTER TABLE t_partial_packed UPDATE pp = 1 WHERE id = 1 SETTINGS mutations_sync = 2;
ALTER TABLE t_partial_packed RENAME COLUMN pp TO p SETTINGS mutations_sync = 2;

SELECT count() FROM t_partial_packed WHERE id = 1 AND p = 1 SETTINGS use_skip_indexes = 0;
SELECT count() FROM t_partial_packed WHERE id = 1 AND p = 1 SETTINGS use_skip_indexes = 1, use_skip_indexes_on_data_read = 0;
SELECT count() FROM t_partial_packed WHERE id = 1 AND p = 1 SETTINGS use_skip_indexes = 1, use_skip_indexes_on_data_read = 1;

DROP TABLE t_partial_packed;
