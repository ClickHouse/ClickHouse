-- Tags: no-fasttest
-- no-fasttest: Substrait is not built in fast test

-- The test profile sets limits, and a step with a limit is not offloaded.
SET max_rows_to_read = 0, max_bytes_to_read = 0, max_bytes_to_read_leaf = 0;

DROP TABLE IF EXISTS t_substrait_offload_self_insert;
DROP TABLE IF EXISTS t_substrait_offload_other_target;
CREATE TABLE t_substrait_offload_self_insert (k Int64) ENGINE = File(Parquet);
CREATE TABLE t_substrait_offload_other_target (k Int64) ENGINE = Null;
INSERT INTO t_substrait_offload_self_insert VALUES (1), (2);

SELECT 'A SELECT offloads the read of the table';
SELECT count() FROM (EXPLAIN SELECT k + 1 FROM t_substrait_offload_self_insert SETTINGS substrait_backend = 'substrait_unreachable_backend') WHERE explain LIKE '%ReadFromSubstraitBackend%';

SELECT 'An insert into another table offloads it too';
INSERT INTO t_substrait_offload_other_target SELECT k + 1 FROM t_substrait_offload_self_insert
SETTINGS substrait_backend = 'substrait_unreachable_backend'; -- { serverError POCO_EXCEPTION }

SELECT 'An insert into the table itself cannot truncate the file, because the offloaded read holds the lock of the table';
INSERT INTO t_substrait_offload_self_insert SELECT k + 1 FROM t_substrait_offload_self_insert
SETTINGS engine_file_truncate_on_insert = 1, substrait_backend = 'substrait_unreachable_backend'; -- { serverError TIMEOUT_EXCEEDED }
SELECT count() FROM t_substrait_offload_self_insert;

DROP TABLE t_substrait_offload_self_insert;
DROP TABLE t_substrait_offload_other_target;
