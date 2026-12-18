-- Tags: no-shared-merge-tree
-- no-shared-merge-tree: the engine does not support the previous sorting keys of a table yet

-- The PREVIOUS [PRIMARY KEY expr] ORDER BY expr clauses are the keys that a MergeTree table had before they were changed
-- by ALTER TABLE ... MODIFY ORDER BY. An engine that does not keep them does not accept the clauses:
-- it would ignore them, and SHOW CREATE TABLE would show them.

DROP TABLE IF EXISTS t_previous_keys_memory;
DROP TABLE IF EXISTS t_previous_keys_log;
DROP TABLE IF EXISTS t_previous_keys_merge_tree;

CREATE TABLE t_previous_keys_memory (a UInt64) ENGINE = Memory PREVIOUS ORDER BY a; -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_previous_keys_log (a UInt64) ENGINE = Log PREVIOUS ORDER BY a; -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_previous_keys_log (a UInt64) ENGINE = Log PREVIOUS PRIMARY KEY a ORDER BY a; -- { serverError BAD_ARGUMENTS }

SELECT count() FROM system.tables WHERE database = currentDatabase() AND name LIKE 't\\_previous\\_keys\\_%';

-- A database engine does not have them either: the clause is not parsed there.
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Atomic PREVIOUS ORDER BY a; -- { clientError SYNTAX_ERROR }
SELECT count() FROM system.databases WHERE name = {CLICKHOUSE_DATABASE_1:String};

-- The engines of the MergeTree family accept them, if the experimental setting allows it.
SET allow_experimental_modify_sorting_key = 0;
CREATE TABLE t_previous_keys_merge_tree (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY b PREVIOUS ORDER BY a; -- { serverError SUPPORT_IS_DISABLED }
SET allow_experimental_modify_sorting_key = 1;
CREATE TABLE t_previous_keys_merge_tree (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY b PREVIOUS ORDER BY a;
SELECT sorting_key FROM system.tables WHERE database = currentDatabase() AND name = 't_previous_keys_merge_tree';
SELECT count() FROM system.tables
WHERE database = currentDatabase() AND name = 't_previous_keys_merge_tree' AND create_table_query LIKE '%PREVIOUS ORDER BY a%';

DROP TABLE t_previous_keys_merge_tree;
