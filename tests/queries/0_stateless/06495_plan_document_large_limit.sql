-- A limit and an offset of a plan document can be any `UInt64` number, as in a query in SQL.

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;

DROP TABLE IF EXISTS t_large_limit;
CREATE TABLE t_large_limit (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_large_limit SELECT number, 9 - number FROM numbers(6);

SELECT '-- the document of a query with a large limit, and its rows';
EXPLAIN plan_document = 1 SELECT dummy FROM system.one LIMIT 18446744073709551615;
RUN PLAN $plan${"version": 1, "result": "l", "nodes": [
  {"id": "r", "op": "read", "table": "system.one", "columns": ["dummy"]},
  {"id": "l", "op": "limit", "input": "r", "limit": 18446744073709551615}]}$plan$;

SELECT '-- sort: the sum of the limit and the offset is larger than the largest number';
RUN PLAN $plan${"version": 1, "result": "s", "nodes": [
  {"id": "r", "op": "read", "table": "t_large_limit", "columns": ["b"]},
  {"id": "s", "op": "sort", "input": "r", "by": ["b ASC"], "limit": 18446744073709551615, "offset": 3}]}$plan$;
SELECT '-- the rows of the query';
SELECT b FROM t_large_limit ORDER BY b LIMIT 18446744073709551615 OFFSET 3;

SELECT '-- limit with ties above a sort';
RUN PLAN $plan${"version": 1, "result": "l", "nodes": [
  {"id": "r", "op": "read", "table": "t_large_limit", "columns": ["b"]},
  {"id": "s", "op": "sort", "input": "r", "by": ["b ASC"]},
  {"id": "l", "op": "limit", "input": "s", "limit": 18446744073709551615, "offset": 4, "with_ties": ["b ASC"]}]}$plan$;

SELECT '-- an offset without a limit: no rows';
RUN PLAN $plan${"version": 1, "result": "l", "nodes": [
  {"id": "r", "op": "read", "table": "t_large_limit", "columns": ["b"]},
  {"id": "l", "op": "limit", "input": "r", "offset": 18446744073709551615}]}$plan$;

SELECT '-- limit_by, then the query';
RUN PLAN $plan${"version": 1, "result": "c", "nodes": [
  {"id": "r", "op": "read", "table": "t_large_limit", "columns": ["b"]},
  {"id": "l", "op": "limit_by", "input": "r", "by": ["b"], "limit": 18446744073709551615},
  {"id": "c", "op": "aggregate", "input": "l", "aggregates": ["count() AS n"]}]}$plan$;
SELECT count() FROM (SELECT b FROM t_large_limit LIMIT 18446744073709551615 BY b);

SELECT '-- a negative limit is refused';
RUN PLAN $plan${"version": 1, "result": "l", "nodes": [
  {"id": "r", "op": "read", "table": "system.one", "columns": ["dummy"]},
  {"id": "l", "op": "limit", "input": "r", "limit": -1}]}$plan$; -- { serverError BAD_ARGUMENTS }

DROP TABLE t_large_limit;
