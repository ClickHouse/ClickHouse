-- Tags: no-shared-merge-tree
-- no-shared-merge-tree: the engine does not support ALTER TABLE ... MODIFY ORDER BY to arbitrary keys yet

-- ALTER TABLE ... MODIFY ORDER BY to an arbitrary sorting key: the existing data parts keep their order
-- and their primary index until merges rewrite them, and queries are correct all the time.

DROP TABLE IF EXISTS t_modify_key;

-- Every INSERT of the test goes to a partition of its own, and the parts with a previous sorting key are not merged
-- in the background, so the parts are merged only by OPTIMIZE.
CREATE TABLE t_modify_key (a UInt64, b UInt64, c String)
ENGINE = MergeTree PARTITION BY intDiv(b, 10000) ORDER BY (a, b)
SETTINGS index_granularity = 100, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, merge_parts_with_previous_sorting_key = 0;

INSERT INTO t_modify_key SELECT number % 100, number, toString(number) FROM numbers(10000);

SELECT '-- the existing data parts do not satisfy the new sorting key';
ALTER TABLE t_modify_key MODIFY ORDER BY (b, a); -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_modify_key MODIFY PRIMARY KEY a; -- { serverError BAD_ARGUMENTS }

SET allow_experimental_modify_sorting_key = 1;

ALTER TABLE t_modify_key MODIFY ORDER BY (b, a);
SHOW CREATE TABLE t_modify_key;

INSERT INTO t_modify_key SELECT number % 100, number + 10000, toString(number + 10000) FROM numbers(10000);

SELECT '-- the version of the sorting key of the parts';
SELECT name, rows, sorting_key_version FROM system.parts WHERE database = currentDatabase() AND table = 't_modify_key' AND active ORDER BY name;

SELECT '-- the primary index of every part is used with the key of the part';
-- The part with the previous key (a, b) has 100 rows with a = 5 in a few of its 100 granules. The part with the key (b, a) is read as a whole.
SELECT count(), sum(b) FROM t_modify_key WHERE a = 5 SETTINGS max_rows_to_read = 11000;
-- The part with the key (b, a) has the row in one of its 100 granules. The part with the previous key (a, b) is read as a whole at most.
SELECT count(), sum(a) FROM t_modify_key WHERE b = 12345 SETTINGS max_rows_to_read = 11000;
SELECT count(), sum(a) FROM t_modify_key WHERE b = 2345 SETTINGS max_rows_to_read = 11000;
-- The same without the primary index.
SELECT count(), sum(b) FROM t_modify_key WHERE a = 5 SETTINGS use_primary_key = 0;
SELECT count(), sum(a) FROM t_modify_key WHERE b = 12345 SETTINGS use_primary_key = 0;
SELECT count(), sum(a) FROM t_modify_key WHERE b = 2345 SETTINGS use_primary_key = 0;

SELECT '-- the order of rows in the parts with a previous sorting key is not the order of the table';
-- (A read that is coordinated with other replicas reads in order anyway and sorts the rows of such parts, see 05987.)
SELECT countIf(explain LIKE '%Read type: InOrder%') FROM (EXPLAIN actions = 1 SELECT b, a FROM t_modify_key ORDER BY b, a LIMIT 3 SETTINGS optimize_read_in_order = 1, query_plan_read_in_order = 1, query_plan_enable_optimizations = 1, enable_parallel_replicas = 0);
SELECT b, a FROM t_modify_key ORDER BY b, a LIMIT 3 SETTINGS optimize_read_in_order = 1;
SELECT b, a FROM t_modify_key ORDER BY b DESC, a DESC LIMIT 3 SETTINGS optimize_read_in_order = 1;
SELECT b, a FROM t_modify_key WHERE b >= 9998 ORDER BY b, a LIMIT 4 SETTINGS optimize_read_in_order = 1;
SELECT a, count(), sum(b) FROM t_modify_key GROUP BY a ORDER BY a LIMIT 3 SETTINGS optimize_aggregation_in_order = 1;
SELECT b, count() FROM t_modify_key GROUP BY b ORDER BY b DESC LIMIT 3 SETTINGS optimize_aggregation_in_order = 1;
SELECT DISTINCT b FROM t_modify_key ORDER BY b LIMIT 3 SETTINGS optimize_distinct_in_order = 1;
SELECT count() FROM (SELECT b FROM t_modify_key ORDER BY b SETTINGS optimize_read_in_order = 1) WHERE b >= 0;
SELECT min(b), max(b), min(a), max(a), count() FROM t_modify_key;

SELECT '-- a mutation keeps the order and the primary index of a part';
ALTER TABLE t_modify_key DELETE WHERE b % 1000 = 7 SETTINGS mutations_sync = 2;
ALTER TABLE t_modify_key UPDATE c = 'x' WHERE b % 1000 = 8 SETTINGS mutations_sync = 2;
SELECT rows, sorting_key_version FROM system.parts WHERE database = currentDatabase() AND table = 't_modify_key' AND active ORDER BY name;
SELECT count(), sum(b) FROM t_modify_key WHERE a = 5 SETTINGS max_rows_to_read = 11000;
SELECT count(), sum(b) FROM t_modify_key WHERE a = 7;
SELECT count(), sum(b) FROM t_modify_key WHERE a = 8 AND c = 'x';
SELECT count() FROM t_modify_key WHERE b = 2345 SETTINGS max_rows_to_read = 11000;

SELECT '-- the table is loaded with its previous keys';
DETACH TABLE t_modify_key SYNC;
ATTACH TABLE t_modify_key;
SELECT rows, sorting_key_version FROM system.parts WHERE database = currentDatabase() AND table = 't_modify_key' AND active ORDER BY name;
SELECT count(), sum(b) FROM t_modify_key WHERE a = 5 SETTINGS max_rows_to_read = 11000;
SELECT count() FROM t_modify_key WHERE b = 12345 SETTINGS max_rows_to_read = 11000;

SELECT '-- a merge writes the rows with the current sorting key';
OPTIMIZE TABLE t_modify_key FINAL;
SELECT rows, sorting_key_version FROM system.parts WHERE database = currentDatabase() AND table = 't_modify_key' AND active ORDER BY name;
SELECT arraySort(groupArray((b, a))) = groupArray((b, a)) FROM (SELECT b, a FROM t_modify_key WHERE _partition_id = '0' ORDER BY _part_offset);
SELECT count(), sum(b) FROM t_modify_key WHERE a = 5;
SELECT count(), sum(a) FROM t_modify_key WHERE b = 12345 SETTINGS max_rows_to_read = 500;
SELECT count(), sum(a) FROM t_modify_key WHERE b = 2345 SETTINGS max_rows_to_read = 500;
SELECT countIf(explain LIKE '%Read type: InOrder%') FROM (EXPLAIN actions = 1 SELECT b, a FROM t_modify_key ORDER BY b, a LIMIT 3 SETTINGS optimize_read_in_order = 1, query_plan_read_in_order = 1, query_plan_enable_optimizations = 1, enable_parallel_replicas = 0);
SELECT b, a FROM t_modify_key ORDER BY b, a LIMIT 3 SETTINGS optimize_read_in_order = 1;
SELECT min(b), max(b), min(a), max(a), count() FROM t_modify_key;

SELECT '-- the direction of a column of the sorting key';
ALTER TABLE t_modify_key MODIFY ORDER BY (a DESC, b);
INSERT INTO t_modify_key SELECT number % 100, number + 20000, toString(number + 20000) FROM numbers(1000);
SELECT rows, sorting_key_version FROM system.parts WHERE database = currentDatabase() AND table = 't_modify_key' AND active ORDER BY name;
SELECT a, b FROM t_modify_key ORDER BY a DESC, b LIMIT 3 SETTINGS optimize_read_in_order = 1;
SELECT count() FROM t_modify_key WHERE b = 12345 SETTINGS max_rows_to_read = 1100;
OPTIMIZE TABLE t_modify_key FINAL;
SELECT rows, sorting_key_version FROM system.parts WHERE database = currentDatabase() AND table = 't_modify_key' AND active ORDER BY name;
SELECT a, b FROM t_modify_key ORDER BY a DESC, b LIMIT 3 SETTINGS optimize_read_in_order = 1;
SELECT count() FROM t_modify_key WHERE a = 5 SETTINGS max_rows_to_read = 2000;

SELECT '-- the primary key';
ALTER TABLE t_modify_key MODIFY PRIMARY KEY a;
SHOW CREATE TABLE t_modify_key;
INSERT INTO t_modify_key SELECT number % 100, number + 30000, toString(number + 30000) FROM numbers(1000);
SELECT rows, sorting_key_version FROM system.parts WHERE database = currentDatabase() AND table = 't_modify_key' AND active ORDER BY name;
SELECT count(), sum(b) FROM t_modify_key WHERE a = 5;
SELECT a, b FROM t_modify_key ORDER BY a DESC, b LIMIT 3 SETTINGS optimize_read_in_order = 1;
OPTIMIZE TABLE t_modify_key FINAL;
SELECT rows, sorting_key_version FROM system.parts WHERE database = currentDatabase() AND table = 't_modify_key' AND active ORDER BY name;
SELECT count(), sum(b) FROM t_modify_key WHERE a = 5;

SELECT '-- the primary key must be a prefix of the sorting key';
ALTER TABLE t_modify_key MODIFY ORDER BY (b, a); -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_modify_key MODIFY PRIMARY KEY b, MODIFY ORDER BY (b, a);
SHOW CREATE TABLE t_modify_key;
SELECT count(), sum(b) FROM t_modify_key WHERE a = 5;
SELECT count(), sum(a) FROM t_modify_key WHERE b IN (2345, 12345, 20345, 30345);

DROP TABLE t_modify_key;

SELECT '-- a change of the primary key alone keeps the parts sorted by the sorting key: the table is read in order';
DROP TABLE IF EXISTS t_modify_key_pk_only;
CREATE TABLE t_modify_key_pk_only (a UInt64, b UInt64, c UInt64)
ENGINE = ReplacingMergeTree ORDER BY (a, b, c)
SETTINGS index_granularity = 100, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, merge_parts_with_previous_sorting_key = 0;

SYSTEM STOP MERGES t_modify_key_pk_only;
INSERT INTO t_modify_key_pk_only SELECT number, number % 10, number FROM numbers(10000);
ALTER TABLE t_modify_key_pk_only MODIFY PRIMARY KEY a;
INSERT INTO t_modify_key_pk_only SELECT number + 10000, number % 10, number FROM numbers(10000);
SHOW CREATE TABLE t_modify_key_pk_only;
SELECT rows, sorting_key_version FROM system.parts WHERE database = currentDatabase() AND table = 't_modify_key_pk_only' AND active ORDER BY name;

SELECT countIf(explain LIKE '%Read type: InOrder%') FROM (EXPLAIN actions = 1 SELECT a, b, c FROM t_modify_key_pk_only ORDER BY a, b, c LIMIT 3 SETTINGS optimize_read_in_order = 1, query_plan_read_in_order = 1, query_plan_enable_optimizations = 1, enable_parallel_replicas = 0);
SELECT a, b, c FROM t_modify_key_pk_only ORDER BY a, b, c LIMIT 3 SETTINGS optimize_read_in_order = 1;
SELECT a, b, c FROM t_modify_key_pk_only ORDER BY a DESC, b DESC, c DESC LIMIT 3 SETTINGS optimize_read_in_order = 1;
SELECT count(), sum(a), groupArray(a) = arraySort(groupArray(a)) FROM (SELECT a FROM t_modify_key_pk_only ORDER BY a, b, c SETTINGS optimize_read_in_order = 1);
-- The primary index of every part is used with the primary key of the part.
SELECT count(), sum(c) FROM t_modify_key_pk_only WHERE a = 5000 SETTINGS max_rows_to_read = 500;
SELECT count(), sum(c) FROM t_modify_key_pk_only WHERE a = 15000 SETTINGS max_rows_to_read = 500;
-- FINAL does not sort the rows of such a part either.
SELECT count(), sum(a) FROM t_modify_key_pk_only FINAL;
SELECT a, b, c FROM t_modify_key_pk_only FINAL ORDER BY a DESC LIMIT 2;

SELECT '-- the same after the last column of the sorting key is removed';
ALTER TABLE t_modify_key_pk_only MODIFY ORDER BY (a, b);
SELECT countIf(explain LIKE '%Read type: InOrder%') FROM (EXPLAIN actions = 1 SELECT a, b FROM t_modify_key_pk_only ORDER BY a, b LIMIT 3 SETTINGS optimize_read_in_order = 1, query_plan_read_in_order = 1, query_plan_enable_optimizations = 1, enable_parallel_replicas = 0);
SELECT a, b FROM t_modify_key_pk_only ORDER BY a, b LIMIT 3 SETTINGS optimize_read_in_order = 1;

SELECT '-- and it is not read in order if the parts are not sorted by the new sorting key';
ALTER TABLE t_modify_key_pk_only MODIFY PRIMARY KEY b, MODIFY ORDER BY (b, a);
SELECT countIf(explain LIKE '%Read type: InOrder%') FROM (EXPLAIN actions = 1 SELECT a, b FROM t_modify_key_pk_only ORDER BY b, a LIMIT 3 SETTINGS optimize_read_in_order = 1, query_plan_read_in_order = 1, query_plan_enable_optimizations = 1, enable_parallel_replicas = 0);
SELECT a, b FROM t_modify_key_pk_only ORDER BY b, a LIMIT 3 SETTINGS optimize_read_in_order = 1;
SYSTEM START MERGES t_modify_key_pk_only;
OPTIMIZE TABLE t_modify_key_pk_only FINAL;
SELECT rows, sorting_key_version FROM system.parts WHERE database = currentDatabase() AND table = 't_modify_key_pk_only' AND active;
SELECT countIf(explain LIKE '%Read type: InOrder%') FROM (EXPLAIN actions = 1 SELECT a, b FROM t_modify_key_pk_only ORDER BY b, a LIMIT 3 SETTINGS optimize_read_in_order = 1, query_plan_read_in_order = 1, query_plan_enable_optimizations = 1, enable_parallel_replicas = 0);
SELECT a, b FROM t_modify_key_pk_only ORDER BY b, a LIMIT 3 SETTINGS optimize_read_in_order = 1;

DROP TABLE t_modify_key_pk_only;
