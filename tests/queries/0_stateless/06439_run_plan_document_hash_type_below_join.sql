-- Values of two types that are equal can have different hashes. The exchanges that bring the rows of a join together hash
-- the values of one type, also when another join is between an exchange and this join.

SET allow_experimental_query_plan_document = 1;
SET enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
SET distributed_plan_execute_locally = 1;
SET param__internal_cascades_cluster_node_count = 4;
SET max_rows_to_group_by = 0;

DROP TABLE IF EXISTS hash_types;
CREATE TABLE hash_types (small UInt32, big UInt64, nullable Nullable(UInt32)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO hash_types SELECT number, number, if(number % 10 = 0, NULL, number) FROM numbers(1000);

SELECT '-- small, small, nullable: all are split';
SELECT count(), sum(t1.small) FROM hash_types AS t1 JOIN hash_types AS t2 ON t1.small = t2.small JOIN hash_types AS t3 ON t1.small = t3.nullable;
RUN PLAN $plan${"version": 1, "result": "t", "nodes": [
  {"id": "a0", "op": "read", "table": "hash_types", "columns": ["small"]},
  {"id": "a1", "op": "project", "input": "a0", "columns": ["small AS a"]},
  {"id": "b0", "op": "read", "table": "hash_types", "columns": ["small"]},
  {"id": "b1", "op": "project", "input": "b0", "columns": ["small AS b"]},
  {"id": "c0", "op": "read", "table": "hash_types", "columns": ["nullable"]},
  {"id": "c1", "op": "project", "input": "c0", "columns": ["nullable AS c"]},
  {"id": "ea", "op": "exchange", "kind": "scatter", "input": "a1", "keys": ["a"]},
  {"id": "eb", "op": "exchange", "kind": "scatter", "input": "b1", "keys": ["b"]},
  {"id": "ec", "op": "exchange", "kind": "scatter", "input": "c1", "keys": ["c"]},
  {"id": "j1", "op": "join", "inputs": ["ea", "eb"], "on": "a = b"},
  {"id": "j2", "op": "join", "inputs": ["j1", "ec"], "on": "a = c"},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "j2"},
  {"id": "t", "op": "aggregate", "input": "g", "aggregates": ["count() AS n", "sum(a) AS s"]}]}$plan$;

SELECT '-- small, small, big: all are split';
SELECT count(), sum(t1.small) FROM hash_types AS t1 JOIN hash_types AS t2 ON t1.small = t2.small JOIN hash_types AS t3 ON t1.small = t3.big;
RUN PLAN $plan${"version": 1, "result": "t", "nodes": [
  {"id": "a0", "op": "read", "table": "hash_types", "columns": ["small"]},
  {"id": "a1", "op": "project", "input": "a0", "columns": ["small AS a"]},
  {"id": "b0", "op": "read", "table": "hash_types", "columns": ["small"]},
  {"id": "b1", "op": "project", "input": "b0", "columns": ["small AS b"]},
  {"id": "c0", "op": "read", "table": "hash_types", "columns": ["big"]},
  {"id": "c1", "op": "project", "input": "c0", "columns": ["big AS c"]},
  {"id": "ea", "op": "exchange", "kind": "scatter", "input": "a1", "keys": ["a"]},
  {"id": "eb", "op": "exchange", "kind": "scatter", "input": "b1", "keys": ["b"]},
  {"id": "ec", "op": "exchange", "kind": "scatter", "input": "c1", "keys": ["c"]},
  {"id": "j1", "op": "join", "inputs": ["ea", "eb"], "on": "a = b"},
  {"id": "j2", "op": "join", "inputs": ["j1", "ec"], "on": "a = c"},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "j2"},
  {"id": "t", "op": "aggregate", "input": "g", "aggregates": ["count() AS n", "sum(a) AS s"]}]}$plan$;

SELECT '-- small, big, nullable: all are split';
SELECT count(), sum(t1.small) FROM hash_types AS t1 JOIN hash_types AS t2 ON t1.small = t2.big JOIN hash_types AS t3 ON t1.small = t3.nullable;
RUN PLAN $plan${"version": 1, "result": "t", "nodes": [
  {"id": "a0", "op": "read", "table": "hash_types", "columns": ["small"]},
  {"id": "a1", "op": "project", "input": "a0", "columns": ["small AS a"]},
  {"id": "b0", "op": "read", "table": "hash_types", "columns": ["big"]},
  {"id": "b1", "op": "project", "input": "b0", "columns": ["big AS b"]},
  {"id": "c0", "op": "read", "table": "hash_types", "columns": ["nullable"]},
  {"id": "c1", "op": "project", "input": "c0", "columns": ["nullable AS c"]},
  {"id": "ea", "op": "exchange", "kind": "scatter", "input": "a1", "keys": ["a"]},
  {"id": "eb", "op": "exchange", "kind": "scatter", "input": "b1", "keys": ["b"]},
  {"id": "ec", "op": "exchange", "kind": "scatter", "input": "c1", "keys": ["c"]},
  {"id": "j1", "op": "join", "inputs": ["ea", "eb"], "on": "a = b"},
  {"id": "j2", "op": "join", "inputs": ["j1", "ec"], "on": "a = c"},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "j2"},
  {"id": "t", "op": "aggregate", "input": "g", "aggregates": ["count() AS n", "sum(a) AS s"]}]}$plan$;

SELECT '-- big, small, small: all are split';
SELECT count(), sum(t1.big) FROM hash_types AS t1 JOIN hash_types AS t2 ON t1.big = t2.small JOIN hash_types AS t3 ON t1.big = t3.small;
RUN PLAN $plan${"version": 1, "result": "t", "nodes": [
  {"id": "a0", "op": "read", "table": "hash_types", "columns": ["big"]},
  {"id": "a1", "op": "project", "input": "a0", "columns": ["big AS a"]},
  {"id": "b0", "op": "read", "table": "hash_types", "columns": ["small"]},
  {"id": "b1", "op": "project", "input": "b0", "columns": ["small AS b"]},
  {"id": "c0", "op": "read", "table": "hash_types", "columns": ["small"]},
  {"id": "c1", "op": "project", "input": "c0", "columns": ["small AS c"]},
  {"id": "ea", "op": "exchange", "kind": "scatter", "input": "a1", "keys": ["a"]},
  {"id": "eb", "op": "exchange", "kind": "scatter", "input": "b1", "keys": ["b"]},
  {"id": "ec", "op": "exchange", "kind": "scatter", "input": "c1", "keys": ["c"]},
  {"id": "j1", "op": "join", "inputs": ["ea", "eb"], "on": "a = b"},
  {"id": "j2", "op": "join", "inputs": ["j1", "ec"], "on": "a = c"},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "j2"},
  {"id": "t", "op": "aggregate", "input": "g", "aggregates": ["count() AS n", "sum(a) AS s"]}]}$plan$;

SELECT '-- small, small, nullable: the second one is a copy';
SELECT count(), sum(t1.small) FROM hash_types AS t1 JOIN hash_types AS t2 ON t1.small = t2.small JOIN hash_types AS t3 ON t1.small = t3.nullable;
RUN PLAN $plan${"version": 1, "result": "t", "nodes": [
  {"id": "a0", "op": "read", "table": "hash_types", "columns": ["small"]},
  {"id": "a1", "op": "project", "input": "a0", "columns": ["small AS a"]},
  {"id": "b0", "op": "read", "table": "hash_types", "columns": ["small"]},
  {"id": "b1", "op": "project", "input": "b0", "columns": ["small AS b"]},
  {"id": "c0", "op": "read", "table": "hash_types", "columns": ["nullable"]},
  {"id": "c1", "op": "project", "input": "c0", "columns": ["nullable AS c"]},
  {"id": "ea", "op": "exchange", "kind": "scatter", "input": "a1", "keys": ["a"]},
  {"id": "eb", "op": "exchange", "kind": "broadcast", "input": "b1"},
  {"id": "ec", "op": "exchange", "kind": "scatter", "input": "c1", "keys": ["c"]},
  {"id": "j1", "op": "join", "inputs": ["ea", "eb"], "on": "a = b"},
  {"id": "j2", "op": "join", "inputs": ["j1", "ec"], "on": "a = c"},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "j2"},
  {"id": "t", "op": "aggregate", "input": "g", "aggregates": ["count() AS n", "sum(a) AS s"]}]}$plan$;

SELECT '-- small, small, big: the second one is a copy';
SELECT count(), sum(t1.small) FROM hash_types AS t1 JOIN hash_types AS t2 ON t1.small = t2.small JOIN hash_types AS t3 ON t1.small = t3.big;
RUN PLAN $plan${"version": 1, "result": "t", "nodes": [
  {"id": "a0", "op": "read", "table": "hash_types", "columns": ["small"]},
  {"id": "a1", "op": "project", "input": "a0", "columns": ["small AS a"]},
  {"id": "b0", "op": "read", "table": "hash_types", "columns": ["small"]},
  {"id": "b1", "op": "project", "input": "b0", "columns": ["small AS b"]},
  {"id": "c0", "op": "read", "table": "hash_types", "columns": ["big"]},
  {"id": "c1", "op": "project", "input": "c0", "columns": ["big AS c"]},
  {"id": "ea", "op": "exchange", "kind": "scatter", "input": "a1", "keys": ["a"]},
  {"id": "eb", "op": "exchange", "kind": "broadcast", "input": "b1"},
  {"id": "ec", "op": "exchange", "kind": "scatter", "input": "c1", "keys": ["c"]},
  {"id": "j1", "op": "join", "inputs": ["ea", "eb"], "on": "a = b"},
  {"id": "j2", "op": "join", "inputs": ["j1", "ec"], "on": "a = c"},
  {"id": "g", "op": "exchange", "kind": "gather", "input": "j2"},
  {"id": "t", "op": "aggregate", "input": "g", "aggregates": ["count() AS n", "sum(a) AS s"]}]}$plan$;

DROP TABLE hash_types;
