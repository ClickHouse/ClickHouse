-- A query with a call of `indexHint` has no plan document. The read returns only the rows of the ranges that the hint
-- keeps, and the plan does not have the condition of the hint as an expression, so a document made from the plan
-- would return other rows.

DROP TABLE IF EXISTS t_doc_hint;

CREATE TABLE t_doc_hint (a UInt32, b UInt32) ENGINE = MergeTree ORDER BY a
SETTINGS index_granularity = 100, index_granularity_bytes = 0;
INSERT INTO t_doc_hint SELECT number, number % 10 FROM numbers(1000);

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

SELECT '-- the hint keeps the first 100 rows of the table';
SELECT count() FROM t_doc_hint WHERE indexHint(a < 10) AND b = 3;

SELECT '-- the query has no document';
EXPLAIN plan_document = 1 SELECT count() FROM t_doc_hint WHERE indexHint(a < 10) AND b = 3; -- { serverError NOT_IMPLEMENTED }

SELECT '-- a document can have the hint in the text of a filter';
RUN PLAN $plan${"version": 1, "result": "t", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_hint", "columns": ["b"], "filter": "indexHint(a < 10) AND (b = 3)"},
  {"id": "t", "op": "aggregate", "input": "r", "aggregates": ["count() AS rows_of_result"]}]}$plan$;

DROP TABLE t_doc_hint;

-- ------------------------------------------------------------

-- A read of a `Merge` table takes the filter above it into itself. The document cannot lose this filter.

SET query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1, query_plan_filter_push_down = 1;

DROP TABLE IF EXISTS merge_export;
DROP TABLE IF EXISTS merge_source;
CREATE TABLE merge_source (v UInt64, w UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO merge_source VALUES (1, 10), (2, 20), (3, 30);
CREATE TABLE merge_export AS merge_source ENGINE = Merge(currentDatabase(), '^merge_source$');

EXPLAIN plan_document = 1 SELECT count() FROM merge_export WHERE v = 1; -- { serverError NOT_IMPLEMENTED }
EXPLAIN plan_document = 1 SELECT w FROM merge_export WHERE v = 1; -- { serverError NOT_IMPLEMENTED }

SELECT '-- without a filter';
SELECT replaceAll(explain, currentDatabase(), 'default') FROM (EXPLAIN plan_document = 1 SELECT sum(w) FROM merge_export);

SELECT '-- a document can read the table with a filter';
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "r", "op": "read", "table": "merge_export", "columns": ["w"], "filter": "v = 1"}]}$plan$;

DROP TABLE merge_export;
DROP TABLE merge_source;

-- ------------------------------------------------------------

-- `__grouping_set` is the name of an internal column of `ROLLUP`, `CUBE` and `GROUPING SETS`, and a document leaves that
-- column out. A query whose own column has this name has no document: otherwise the document would lose the column.

DROP TABLE IF EXISTS t_doc_grouping_set;
CREATE TABLE t_doc_grouping_set (x UInt64) ENGINE = Memory;

EXPLAIN plan_document = 1 SELECT x + 1 AS __grouping_set FROM t_doc_grouping_set; -- { serverError NOT_IMPLEMENTED }
EXPLAIN plan_document = 1 SELECT x AS __grouping_set FROM t_doc_grouping_set; -- { serverError NOT_IMPLEMENTED }
EXPLAIN plan_document = 1
SELECT x + 1 AS __grouping_set, count() FROM t_doc_grouping_set GROUP BY ROLLUP(x); -- { serverError NOT_IMPLEMENTED }

DROP TABLE t_doc_grouping_set;

-- ------------------------------------------------------------

-- With `prefer_column_name_to_alias`, two columns of a query can have one name and different values. A document finds a
-- column by its name, so such a query has no document: otherwise the document would return one of the values two times.

SET prefer_column_name_to_alias = 1;

DROP TABLE IF EXISTS t_doc_one_name;
CREATE TABLE t_doc_one_name (x UInt64, y UInt64) ENGINE = Memory;
INSERT INTO t_doc_one_name VALUES (1, 10);

SELECT '-- different values';
SELECT x, y AS x FROM t_doc_one_name;
EXPLAIN plan_document = 1 SELECT x, y AS x FROM t_doc_one_name; -- { serverError NOT_IMPLEMENTED }
EXPLAIN plan_document = 1 SELECT x, x + y AS x FROM t_doc_one_name; -- { serverError NOT_IMPLEMENTED }

SELECT '-- one value two times';
SELECT x, x, x + y AS s, x + y AS s FROM t_doc_one_name;
EXPLAIN plan_document = 1 SELECT x, x, x + y AS s, x + y AS s FROM t_doc_one_name;

DROP TABLE t_doc_one_name;

-- ------------------------------------------------------------

-- `additional_table_filters` and `additional_result_filter` add filters to the plan of a query, and also to the plan of
-- `RUN PLAN`. A query with such a filter has no document: otherwise the filter would run two times in the same session.

SET prefer_column_name_to_alias = DEFAULT;

DROP TABLE IF EXISTS t_doc_filters;
CREATE TABLE t_doc_filters (x UInt64) ENGINE = Memory;

EXPLAIN plan_document = 1
SELECT x FROM t_doc_filters SETTINGS additional_result_filter = 'rowNumberInBlock() % 2 = 0'; -- { serverError NOT_IMPLEMENTED }
EXPLAIN plan_document = 1
SELECT x FROM t_doc_filters SETTINGS additional_table_filters = {'t_doc_filters': 'rowNumberInBlock() % 2 = 0'}; -- { serverError NOT_IMPLEMENTED }

SET additional_result_filter = 'rowNumberInBlock() % 2 = 0';
EXPLAIN plan_document = 1 SELECT x FROM t_doc_filters; -- { serverError NOT_IMPLEMENTED }
EXPLAIN plan_document = 1
RUN PLAN '{"version": 1, "result": "r", "nodes": [{"id": "r", "op": "read", "table": "t_doc_filters", "columns": ["x"]}]}'; -- { serverError NOT_IMPLEMENTED }

DROP TABLE t_doc_filters;

-- ------------------------------------------------------------

SET additional_result_filter = DEFAULT;
SET max_threads = 1, max_block_size = 65505;
SET optimize_aggregation_in_order = 0;

DROP TABLE IF EXISTS t_doc_names;
CREATE TABLE t_doc_names (x UInt64, y UInt64) ENGINE = MergeTree ORDER BY x;
INSERT INTO t_doc_names VALUES (1, 1), (2, 2), (3, 3);

-- The document names the planner's column `__table1.x` `x`. With such an alias of the query, two columns with different
-- values would get one name, and the document would return one of the values two times.
SELECT '-- an alias like a name of the planner';
SELECT x, y + 100 AS `__table1.x` FROM t_doc_names ORDER BY x;
EXPLAIN plan_document = 1 SELECT x, y + 100 AS `__table1.x` FROM t_doc_names ORDER BY x; -- { serverError NOT_IMPLEMENTED }
EXPLAIN plan_document = 1 SELECT x, sum(y) + 100 AS `__table1.x` FROM t_doc_names GROUP BY x; -- { serverError NOT_IMPLEMENTED }
EXPLAIN plan_document = 1
SELECT x, `__table1.x` FROM (SELECT x, y + 100 AS `__table1.x` FROM t_doc_names) ORDER BY x; -- { serverError NOT_IMPLEMENTED }

SELECT '-- the same value with both names';
EXPLAIN plan_document = 1 SELECT x, x AS `__table1.x` FROM t_doc_names;

-- `blockSize` must see only the rows that passed the filter below it, so the document has two conditions. Without
-- `query_plan_merge_filters` the server does not run the parts of an `AND` as filters one after the other.
SELECT '-- `blockSize` after a filter';
SELECT x FROM (SELECT x FROM t_doc_names WHERE y > 1) WHERE blockSize() = 2 ORDER BY x
SETTINGS query_plan_merge_filters = 0, optimize_move_to_prewhere = 0;
EXPLAIN plan_document = 1
SELECT x FROM (SELECT x FROM t_doc_names WHERE y > 1) WHERE blockSize() = 2 ORDER BY x
SETTINGS query_plan_merge_filters = 0, optimize_move_to_prewhere = 0;
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_names", "columns": ["x"], "filter": "y > 1"},
  {"id": "f", "op": "filter", "input": "r", "condition": "blockSize() = 2"},
  {"id": "s", "op": "sort", "input": "f", "by": ["x"]}]}$plan$
SETTINGS query_plan_merge_filters = 0, optimize_move_to_prewhere = 0;

DROP TABLE t_doc_names;

-- ------------------------------------------------------------

-- Without rows, an aggregation with only constant keys returns no row, and an aggregation without keys returns one row.
-- The plan has no keys in both cases, so the first one has no document: its document would return one row too.

SET max_threads = DEFAULT, max_block_size = DEFAULT;

SET empty_result_for_aggregation_by_constant_keys_on_empty_set = 1, empty_result_for_aggregation_by_empty_set = 0;

DROP TABLE IF EXISTS t_doc_constant_keys;
CREATE TABLE t_doc_constant_keys (x UInt8) ENGINE = MergeTree ORDER BY x;
INSERT INTO t_doc_constant_keys VALUES (1);

SELECT '-- constant keys';
SELECT count() FROM t_doc_constant_keys WHERE x = 0 GROUP BY 1 + 1;
EXPLAIN plan_document = 1 SELECT count() FROM t_doc_constant_keys WHERE x = 0 GROUP BY 1 + 1; -- { serverError NOT_IMPLEMENTED }
EXPLAIN plan_document = 1 SELECT count() FROM t_doc_constant_keys WHERE x = 0 GROUP BY GROUPING SETS (('a'), ('b')); -- { serverError NOT_IMPLEMENTED }
EXPLAIN plan_document = 1
SELECT count() FROM t_doc_constant_keys WHERE 0 IN (SELECT count() FROM t_doc_constant_keys WHERE x = 0 GROUP BY 'a'); -- { serverError NOT_IMPLEMENTED }

SELECT '-- no keys';
SELECT count() FROM t_doc_constant_keys WHERE x = 0;
EXPLAIN plan_document = 1 SELECT count() FROM t_doc_constant_keys WHERE x = 0
SETTINGS query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1, optimize_aggregation_in_order = 0;

SELECT '-- a constant key and a column';
EXPLAIN plan_document = 1 SELECT count() FROM t_doc_constant_keys WHERE x = 0 GROUP BY 'a', x
SETTINGS query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1, optimize_aggregation_in_order = 0;

SELECT '-- a constant key in a document';
RUN PLAN $plan${"version": 1, "result": "p", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_constant_keys", "columns": ["x"], "filter": "x = 0"},
  {"id": "a", "op": "aggregate", "input": "r", "keys": ["'a'"], "aggregates": ["count() AS c"]},
  {"id": "p", "op": "project", "input": "a", "columns": ["c"]}]}$plan$;

DROP TABLE t_doc_constant_keys;

-- ------------------------------------------------------------

-- A read computes the missing columns from their `DEFAULT` after `PREWHERE` dropped rows. A plan document does not say when
-- the condition of a read runs, so the export refuses a default that depends on the rows of the read.

SET make_distributed_plan = 0;

DROP TABLE IF EXISTS default_merge;
DROP TABLE IF EXISTS default_values;
CREATE TABLE default_values (x UInt64) ENGINE = ReplacingMergeTree ORDER BY x;
INSERT INTO default_values SELECT number FROM numbers(5);
ALTER TABLE default_values ADD COLUMN row_number UInt64 DEFAULT rowNumberInAllBlocks(), ADD COLUMN twice UInt64 DEFAULT x * 2;
-- The columns of this table have no defaults, and the ones of `default_values` have.
CREATE TABLE default_merge (x UInt64, row_number UInt64, twice UInt64) ENGINE = Merge(currentDatabase(), '^default_values$');

EXPLAIN plan_document = 1 SELECT x, row_number FROM default_values PREWHERE x > 2; -- { serverError NOT_IMPLEMENTED }
EXPLAIN plan_document = 1 SELECT x, row_number FROM default_values FINAL PREWHERE x > 2; -- { serverError NOT_IMPLEMENTED }
EXPLAIN plan_document = 1 SELECT x, row_number FROM default_merge PREWHERE x > 2; -- { serverError NOT_IMPLEMENTED }

SELECT 'a default that depends only on the row';
EXPLAIN plan_document = 1 SELECT x, twice FROM default_values PREWHERE x > 2;
EXPLAIN plan_document = 1 SELECT x, twice FROM default_merge PREWHERE x > 2;

SELECT 'no part needs the default';
OPTIMIZE TABLE default_values FINAL;
EXPLAIN plan_document = 1 SELECT x, row_number FROM default_values PREWHERE x > 2;

DROP TABLE default_merge;
DROP TABLE default_values;
