-- A `read` node of a plan document with `"final": true` reads the table as `FROM table FINAL` does.

DROP TABLE IF EXISTS t_doc_versions;

CREATE TABLE t_doc_versions (v_key UInt64, v_value UInt64, v_version UInt64)
ENGINE = ReplacingMergeTree(v_version) ORDER BY v_key
-- With small granules the nodes of a cluster get different ranges of the keys.
SETTINGS index_granularity = 4;
-- Without merges the table keeps both versions of a key, so `FINAL` has rows to choose from.
SYSTEM STOP MERGES t_doc_versions;
INSERT INTO t_doc_versions SELECT number, number, 1 FROM numbers(100);
INSERT INTO t_doc_versions SELECT number, number + 1000, 2 FROM numbers(50);

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

SELECT '-- without `final` the node returns all versions';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_versions", "columns": ["v_key", "v_value"]},
  {"id": "a", "op": "aggregate", "input": "r", "aggregates": ["count() AS rows", "sum(v_value) AS total"]}]}$plan$;

SELECT '-- with `final` it returns the last version of each key, then the same query';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_versions", "columns": ["v_key", "v_value"], "final": true},
  {"id": "a", "op": "aggregate", "input": "r", "aggregates": ["count() AS rows", "sum(v_value) AS total"]}]}$plan$;
SELECT count() AS rows, sum(v_value) AS total FROM t_doc_versions FINAL;

SELECT '-- the condition of the node is for the rows that `FINAL` returns, then the same query';
-- The first versions of the keys 48 and 49 pass the condition, but `FINAL` does not return them.
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_versions", "columns": ["v_key", "v_value"], "filter": "v_value BETWEEN 48 AND 52", "final": true},
  {"id": "s", "op": "sort", "input": "r", "by": ["v_key ASC"]}]}$plan$;
SELECT v_key, v_value FROM t_doc_versions FINAL WHERE v_value BETWEEN 48 AND 52 ORDER BY v_key;

SELECT '-- the document of a query with `FINAL`';
EXPLAIN plan_document = 1 SELECT v_key, v_value FROM t_doc_versions FINAL WHERE v_value BETWEEN 48 AND 52
SETTINGS query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1, query_plan_merge_filters = 1,
    optimize_move_to_prewhere = 1, optimize_move_to_prewhere_if_final = 0;

SELECT '-- a condition on the sorting key that the server moved to `PREWHERE`';
EXPLAIN plan_document = 1 SELECT v_key, v_value FROM t_doc_versions FINAL WHERE v_key < 3
SETTINGS query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1, query_plan_merge_filters = 1,
    optimize_move_to_prewhere = 1, optimize_move_to_prewhere_if_final = 1;

SELECT '-- `PREWHERE` on another column drops rows before `FINAL`, which a document cannot say';
SELECT v_key, v_value FROM t_doc_versions FINAL PREWHERE v_value < 2 ORDER BY v_key;
EXPLAIN plan_document = 1 SELECT v_key, v_value FROM t_doc_versions FINAL PREWHERE v_value < 2; -- { serverError NOT_IMPLEMENTED }

SELECT '-- a table that has no `FINAL`';
DROP TABLE IF EXISTS t_doc_plain;
CREATE TABLE t_doc_plain (p_key UInt64) ENGINE = Log;
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_plain", "columns": ["p_key"], "final": true}]}$plan$; -- { serverError ILLEGAL_FINAL }
DROP TABLE t_doc_plain;

SELECT '-- the field must be `true` or `false`';
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_versions", "columns": ["v_key"], "final": 1}]}$plan$; -- { serverError BAD_ARGUMENTS }

-- A document with `exchange` nodes is a plan for a cluster. Here all its parts run on this server.
SET distributed_plan_execute_locally = 1;
SET param__internal_cascades_cluster_node_count = 4;
-- With a limit on the groups, the optimizer keeps every aggregation on one node.
SET max_rows_to_group_by = 0;

SELECT '-- a read with `FINAL` by all nodes of a cluster: the versions of one key go to one node';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_versions", "columns": ["v_key", "v_value"], "mode": "parallel", "final": true},
  {"id": "g", "op": "exchange", "input": "r", "kind": "gather"},
  {"id": "a", "op": "aggregate", "input": "g", "aggregates": ["count() AS rows", "sum(v_value) AS total"]}]}$plan$;

SELECT '-- the document of that plan keeps the field';
EXPLAIN plan_document = 1 RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "r", "op": "read", "table": "t_doc_versions", "columns": ["v_key", "v_value"], "mode": "parallel", "final": true},
  {"id": "g", "op": "exchange", "input": "r", "kind": "gather"},
  {"id": "a", "op": "aggregate", "input": "g", "aggregates": ["count() AS rows", "sum(v_value) AS total"]}]}$plan$;

DROP TABLE t_doc_versions;

-- ------------------------------------------------------------

-- A `read` node of a plan document for one node can name a table of another engine than `MergeTree`, and the document
-- of a query that reads such a table has a `read` node with the name of the table.

DROP TABLE IF EXISTS t_doc_memory;
DROP TABLE IF EXISTS t_doc_stripe;

CREATE TABLE t_doc_memory (m_id UInt64, m_name String) ENGINE = Memory;
CREATE TABLE t_doc_stripe (l_id UInt64, l_value UInt64) ENGINE = StripeLog;
INSERT INTO t_doc_memory SELECT number, 'n' || toString(number) FROM numbers(6);
INSERT INTO t_doc_stripe SELECT number, number * 10 FROM numbers(6);

SELECT '-- a join of a `Memory` table and a `StripeLog` table, then the same query';
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "m", "op": "read", "table": "t_doc_memory", "columns": ["m_id", "m_name"], "filter": "m_id < 4"},
  {"id": "l", "op": "read", "table": "t_doc_stripe", "columns": ["l_id", "l_value"]},
  {"id": "j", "op": "join", "inputs": ["m", "l"], "on": "m_id = l_id"},
  {"id": "p", "op": "project", "input": "j", "columns": ["m_name", "l_value"]},
  {"id": "s", "op": "sort", "input": "p", "by": ["m_name ASC"]}]}$plan$;
SELECT m_name, l_value FROM t_doc_memory JOIN t_doc_stripe ON m_id = l_id WHERE m_id < 4 ORDER BY m_name;

SELECT '-- the document of that query';
EXPLAIN plan_document = 1
SELECT m_name, l_value FROM t_doc_memory JOIN t_doc_stripe ON m_id = l_id WHERE m_id < 4 ORDER BY m_name
SETTINGS enable_join_runtime_filters = 0, query_plan_join_swap_table = 0, query_plan_optimize_join_order_limit = 0,
    optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1, query_plan_merge_filters = 1,
    query_plan_filter_push_down = 1, query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1;

SELECT '-- a query without a table reads the table `system.one`';
EXPLAIN plan_document = 1 SELECT 1 + 1 AS two
SETTINGS query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1;

SELECT '-- a document that reads the table `system.one`';
RUN PLAN $plan${"version": 1, "result": "p", "nodes": [
  {"id": "r", "op": "read", "table": "system.one", "columns": ["dummy"]},
  {"id": "p", "op": "project", "input": "r", "columns": ["dummy + 41 AS answer"]}]}$plan$;

SELECT '-- a table function has no name that a document can read';
EXPLAIN plan_document = 1 SELECT number FROM numbers(10); -- { serverError NOT_IMPLEMENTED }

SELECT '-- a temporary table is only in this session';
CREATE TEMPORARY TABLE t_doc_temporary (x UInt64);
EXPLAIN plan_document = 1 SELECT x FROM t_doc_temporary; -- { serverError NOT_IMPLEMENTED }
DROP TEMPORARY TABLE t_doc_temporary;

DROP TABLE t_doc_memory;
DROP TABLE t_doc_stripe;

-- ------------------------------------------------------------

-- A `read` node of a plan document with `sample` reads a part of the rows as `FROM table SAMPLE` does, and
-- `sample_offset` is the `OFFSET` of that clause.

DROP TABLE IF EXISTS t_sample_visits;
DROP TABLE IF EXISTS t_sample_latest;
DROP TABLE IF EXISTS t_sample_no_key;

CREATE TABLE t_sample_visits (user UInt32, amount UInt64) ENGINE = MergeTree ORDER BY (intHash32(user), user) SAMPLE BY intHash32(user);
-- A merge between the planning and the read of a worker would change the parts that the plan names.
SYSTEM STOP MERGES t_sample_visits;
INSERT INTO t_sample_visits SELECT number, number % 100 FROM numbers(10000);

-- Each user has two rows in two parts, and `FINAL` returns the second one.
CREATE TABLE t_sample_latest (user UInt32, amount UInt64) ENGINE = ReplacingMergeTree ORDER BY (intHash32(user), user)
SAMPLE BY intHash32(user);
SYSTEM STOP MERGES t_sample_latest;
INSERT INTO t_sample_latest SELECT number, number % 100 FROM numbers(2000);
INSERT INTO t_sample_latest SELECT number, 1000 + number % 100 FROM numbers(2000);

CREATE TABLE t_sample_no_key (user UInt32) ENGINE = MergeTree ORDER BY user;

SELECT '-- a ratio, then the same query';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "r", "op": "read", "table": "t_sample_visits", "columns": ["user", "amount"], "sample": "1/10"},
  {"id": "a", "op": "aggregate", "input": "r", "aggregates": ["count() AS c", "sum(user) AS users", "sum(amount) AS total"]}]}$plan$;
SELECT count(), sum(user), sum(amount) FROM t_sample_visits SAMPLE 1/10;

SELECT '-- a ratio as a decimal number and an offset, then the same query';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "r", "op": "read", "table": "t_sample_visits", "columns": ["user", "amount"], "sample": "0.1", "sample_offset": "1/2"},
  {"id": "a", "op": "aggregate", "input": "r", "aggregates": ["count() AS c", "sum(user) AS users", "sum(amount) AS total"]}]}$plan$;
SELECT count(), sum(user), sum(amount) FROM t_sample_visits SAMPLE 0.1 OFFSET 1/2;

SELECT '-- a ratio with a filter and FINAL, then the same query';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "r", "op": "read", "table": "t_sample_latest", "columns": ["user", "amount"], "filter": "amount < 1050", "final": true,
   "sample": "1/4"},
  {"id": "a", "op": "aggregate", "input": "r", "aggregates": ["count() AS c", "sum(user) AS users", "sum(amount) AS total"]}]}$plan$;
SELECT count(), sum(user), sum(amount) FROM t_sample_latest FINAL SAMPLE 1/4 WHERE amount < 1050;

SELECT '-- the column _sample_factor, then the same query';
RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "r", "op": "read", "table": "t_sample_visits", "columns": ["amount", "_sample_factor"], "sample": "1/10"},
  {"id": "a", "op": "aggregate", "input": "r", "aggregates": ["sum(amount * _sample_factor) AS total"]}]}$plan$;
SELECT sum(amount * _sample_factor) FROM t_sample_visits SAMPLE 1/10;

SELECT '-- the documents of queries: a ratio, a ratio with an offset';
SET query_plan_merge_expressions = 1, query_plan_remove_unused_columns = 1, optimize_aggregation_in_order = 0;
SET optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1;
EXPLAIN plan_document = 1 SELECT count(), sum(amount) FROM t_sample_visits SAMPLE 1/10 WHERE amount < 50;
EXPLAIN plan_document = 1 SELECT count(), sum(amount) FROM t_sample_visits SAMPLE 0.1 OFFSET 1/2;

SELECT '-- the document of a document';
EXPLAIN plan_document = 1 RUN PLAN $plan${"version": 1, "result": "a", "nodes": [
  {"id": "r", "op": "read", "table": "t_sample_visits", "columns": ["user", "amount"], "sample": "0.1", "sample_offset": "1/2"},
  {"id": "a", "op": "aggregate", "input": "r", "aggregates": ["count() AS c", "sum(amount) AS total"]}]}$plan$;

SELECT '-- an offset without a ratio';
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "r", "op": "read", "table": "t_sample_visits", "columns": ["user"], "sample_offset": "1/2"}]}$plan$; -- { serverError BAD_ARGUMENTS }

SELECT '-- a ratio that is not a number';
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "r", "op": "read", "table": "t_sample_visits", "columns": ["user"], "sample": "half"}]}$plan$; -- { serverError SYNTAX_ERROR }

SELECT '-- a ratio with more text after it';
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "r", "op": "read", "table": "t_sample_visits", "columns": ["user"], "sample": "1/10 WHERE user > 5"}]}$plan$; -- { serverError SYNTAX_ERROR }

SELECT '-- a table without a sampling key';
RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "r", "op": "read", "table": "t_sample_no_key", "columns": ["user"], "sample": "1/10"}]}$plan$; -- { serverError SAMPLING_NOT_SUPPORTED }

SELECT '-- a cluster: every node reads a part of the sampled rows';
RUN PLAN $plan${"version": 1, "result": "fa", "nodes": [
  {"id": "r", "op": "read", "table": "t_sample_visits", "columns": ["user", "amount"], "mode": "parallel", "sample": "1/10"},
  {"id": "pa", "op": "aggregate", "input": "r", "aggregates": ["count() AS c", "sum(user) AS users", "sum(amount) AS total"],
   "phase": "partial"},
  {"id": "g", "op": "exchange", "input": "pa", "kind": "gather"},
  {"id": "fa", "op": "aggregate", "phase": "final", "input": "g"}]}$plan$;

SELECT '-- the document of that plan';
EXPLAIN plan_document = 1 RUN PLAN $plan${"version": 1, "result": "fa", "nodes": [
  {"id": "r", "op": "read", "table": "t_sample_visits", "columns": ["user", "amount"], "mode": "parallel", "sample": "1/10"},
  {"id": "pa", "op": "aggregate", "input": "r", "aggregates": ["count() AS c", "sum(user) AS users", "sum(amount) AS total"],
   "phase": "partial"},
  {"id": "g", "op": "exchange", "input": "pa", "kind": "gather"},
  {"id": "fa", "op": "aggregate", "phase": "final", "input": "g"}]}$plan$;

DROP TABLE t_sample_visits;
DROP TABLE t_sample_latest;
DROP TABLE t_sample_no_key;

-- ------------------------------------------------------------

-- The filter of a `read` node becomes `PREWHERE` in a plan for one node, as in a query in SQL.

SET optimize_move_to_prewhere_if_final = 1, move_all_conditions_to_prewhere = 1, enable_multiple_prewhere_read_steps = 1;
SET allow_reorder_prewhere_conditions = 0;

DROP TABLE IF EXISTS t_local_prewhere;
CREATE TABLE t_local_prewhere (a UInt64, b UInt64, c UInt64, s String) ENGINE = ReplacingMergeTree ORDER BY (a, b)
SETTINGS index_granularity = 64, min_bytes_for_wide_part = 0;
SYSTEM STOP MERGES t_local_prewhere;
INSERT INTO t_local_prewhere SELECT number, number % 100, number % 7, toString(number) FROM numbers(1000);
INSERT INTO t_local_prewhere SELECT number, number % 100, number % 5, toString(number) FROM numbers(1000);

SELECT '-- the conditions in the order of the document';
EXPLAIN actions = 1, compact = 0, pretty = 0 RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "r", "op": "read", "table": "t_local_prewhere", "columns": ["s"], "filter": "c = 3 AND b > 90"}]}$plan$;
EXPLAIN actions = 1, compact = 0, pretty = 0 RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "r", "op": "read", "table": "t_local_prewhere", "columns": ["s"], "filter": "b > 90 AND c = 3"}]}$plan$;

SELECT '-- the rows of the document, then of the query';
RUN PLAN $plan${"version": 1, "result": "t", "nodes": [
  {"id": "r", "op": "read", "table": "t_local_prewhere", "columns": ["a", "s"], "filter": "c = 3 AND b > 90"},
  {"id": "t", "op": "aggregate", "input": "r", "aggregates": ["sum(a) AS total", "sum(length(s)) AS size", "count() AS n"]}]}$plan$;
SELECT sum(a), sum(length(s)), count() FROM t_local_prewhere WHERE c = 3 AND b > 90;

SELECT '-- FINAL: a condition on a column out of the sorting key stays above the read';
EXPLAIN actions = 1, compact = 0, pretty = 0 RUN PLAN $plan${"version": 1, "result": "r", "nodes": [
  {"id": "r", "op": "read", "table": "t_local_prewhere", "final": true, "columns": ["s"], "filter": "c = 3 AND b > 90"}]}$plan$;
RUN PLAN $plan${"version": 1, "result": "t", "nodes": [
  {"id": "r", "op": "read", "table": "t_local_prewhere", "final": true, "columns": ["a", "s"], "filter": "c = 3 AND b > 90"},
  {"id": "t", "op": "aggregate", "input": "r", "aggregates": ["sum(a) AS total", "sum(length(s)) AS size", "count() AS n"]}]}$plan$;
SELECT sum(a), sum(length(s)), count() FROM t_local_prewhere FINAL WHERE c = 3 AND b > 90;

DROP TABLE t_local_prewhere;
