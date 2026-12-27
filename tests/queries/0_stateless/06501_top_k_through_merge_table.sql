-- Tags: no-object-storage
-- Tag no-object-storage: the top-n is not pushed to tables on remote disks.

-- `ORDER BY ... LIMIT n` over a `Merge` table goes to the read of each table for which the lazy read of the other columns pays off.

SET enable_analyzer = 1;
SET query_plan_top_k_through_merge_table = 1;
SET query_plan_optimize_lazy_materialization = 1;
SET query_plan_max_limit_for_lazy_materialization = 10000;
SET optimize_read_in_order = 1;
SET enable_parallel_replicas = 0;
SET make_distributed_plan = 0;
SET max_rows_to_sort = 0, max_bytes_to_sort = 0;

-- 100 granules and 200 MB of `s` in each table.
CREATE TABLE t_a (id UInt64, k UInt64, __top_k_key_1 UInt64, s String) ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 1000, index_granularity_bytes = 10485760, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
CREATE TABLE t_b AS t_a;
CREATE TABLE t_c (id UInt64, k Int8, s String) ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 1000, index_granularity_bytes = 10485760, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;
INSERT INTO t_a SELECT number, cityHash64(number) % 1000003, number, 'a' || number || repeat('x', 2000) FROM numbers(100000);
INSERT INTO t_b SELECT number, cityHash64(number, 1) % 1000003, number, 'b' || number || repeat('x', 2000) FROM numbers(100000);
INSERT INTO t_c SELECT number, number % 256 - 128, 'c' || number || repeat('x', 2000) FROM numbers(100000);

CREATE TABLE m_ab (id UInt64, k UInt64, s String) ENGINE = Merge(currentDatabase(), '^t_[ab]$');
CREATE TABLE m_name AS t_a ENGINE = Merge(currentDatabase(), '^t_[ab]$');
CREATE TABLE m_type (id UInt64, k String, s String) ENGINE = Merge(currentDatabase(), '^t_[ac]$');

SELECT '-- lazy reads in the plan';
SELECT 'column', countIf(explain LIKE '%LazilyReadFromMergeTree%') FROM (EXPLAIN SELECT * FROM m_ab ORDER BY k, id LIMIT 3);
SELECT 'expression', countIf(explain LIKE '%LazilyReadFromMergeTree%') FROM (EXPLAIN SELECT * FROM m_ab ORDER BY k % 1000, id LIMIT 3);
SELECT 'other type', countIf(explain LIKE '%LazilyReadFromMergeTree%') FROM (EXPLAIN SELECT * FROM m_type ORDER BY k, id LIMIT 3);
SELECT 'constant key', countIf(explain LIKE '%LazilyReadFromMergeTree%') FROM (EXPLAIN SELECT _table, * FROM m_ab ORDER BY _table DESC, k, id LIMIT 3);
SELECT 'nested', countIf(explain LIKE '%LazilyReadFromMergeTree%') FROM (EXPLAIN SELECT * FROM merge(currentDatabase(), '^m_ab$') ORDER BY k % 1000, id LIMIT 3);
SELECT 'rows of all tables', countIf(explain LIKE '%LazilyReadFromMergeTree%') FROM (EXPLAIN SELECT id, k, s FROM merge(currentDatabase(), '^(m_ab|m_name)$') ORDER BY k LIMIT 3 SETTINGS query_plan_max_limit_for_lazy_materialization = 12);
SELECT 'disabled', countIf(explain LIKE '%LazilyReadFromMergeTree%') FROM (EXPLAIN SELECT * FROM m_ab ORDER BY k, id LIMIT 3 SETTINGS query_plan_top_k_through_merge_table = 0);

SELECT '-- not pushed';
SELECT 'narrow', countIf(explain LIKE '%top-n of the table%') FROM (EXPLAIN SELECT id, k FROM m_ab ORDER BY k LIMIT 3);
SELECT 'large limit', countIf(explain LIKE '%top-n of the table%') FROM (EXPLAIN SELECT * FROM m_ab ORDER BY k LIMIT 80);
SELECT 'huge limit', countIf(explain LIKE '%top-n of the table%') FROM (EXPLAIN SELECT * FROM m_ab ORDER BY k LIMIT 9223372036854775808 SETTINGS query_plan_max_limit_for_lazy_materialization = 0);
SELECT 'many rows of all tables', countIf(explain LIKE '%top-n of the table%') FROM (EXPLAIN SELECT id, k, s FROM merge(currentDatabase(), '^(m_ab|m_name)$') ORDER BY k LIMIT 3 SETTINGS query_plan_max_limit_for_lazy_materialization = 11);
SELECT 'filter', countIf(explain LIKE '%top-n of the table%') FROM (EXPLAIN SELECT * FROM m_ab WHERE k % 2 = 0 ORDER BY k LIMIT 3);
SELECT 'read in order', countIf(explain LIKE '%top-n of the table%') FROM (EXPLAIN SELECT * FROM m_ab ORDER BY id LIMIT 3);
SELECT 'with ties', countIf(explain LIKE '%top-n of the table%') FROM (EXPLAIN SELECT * FROM m_ab ORDER BY k LIMIT 3 WITH TIES);
SELECT 'exact rows', countIf(explain LIKE '%top-n of the table%') FROM (EXPLAIN SELECT * FROM m_ab ORDER BY k LIMIT 3 SETTINGS exact_rows_before_limit = 1);
SELECT 'sort limits', countIf(explain LIKE '%top-n of the table%') FROM (EXPLAIN SELECT * FROM m_ab ORDER BY k LIMIT 3 SETTINGS max_rows_to_sort = 1000000);
SELECT 'stateful', countIf(explain LIKE '%top-n of the table%') FROM (EXPLAIN SELECT id, s FROM m_ab ORDER BY k + rowNumberInAllBlocks() LIMIT 3);

SELECT '-- results';
SELECT id, k, substring(s, 1, 8) FROM m_ab ORDER BY k, id LIMIT 3;
SELECT id, k, substring(s, 1, 8) FROM m_ab ORDER BY k DESC, id LIMIT 2 OFFSET 2;
SELECT _table, id, k, substring(s, 1, 8) FROM m_ab ORDER BY _table DESC, k, id LIMIT 3;
SELECT id, k, substring(s, 1, 8) FROM m_type ORDER BY k, id LIMIT 3;
SELECT id, k, substring(s, 1, 8) FROM m_type ORDER BY k DESC, id LIMIT 3;
SELECT id, k, substring(s, 1, 8) FROM merge(currentDatabase(), '^m_ab$') ORDER BY k % 1000, k, id LIMIT 3;
-- Not pushed: the name of a computed sort key would be the name of a column.
SELECT id, k, __top_k_key_1, substring(s, 1, 8) FROM m_name ORDER BY k % 1000, k + 1, id LIMIT 3;
