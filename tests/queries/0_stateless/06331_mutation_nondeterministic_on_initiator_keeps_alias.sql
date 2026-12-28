-- https://github.com/ClickHouse/ClickHouse/issues/143232
-- Folding a non-deterministic function on the initiator must keep its alias,
-- otherwise a reference to the alias binds to the column with the same name.

SET mutations_sync = 1, mutations_execute_nondeterministic_on_initiator = 1, prefer_column_name_to_alias = 0;

DROP TABLE IF EXISTS t_mutation_alias;
CREATE TABLE t_mutation_alias (id UInt64, s String, v UInt64) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_mutation_alias VALUES (1, 'other', 0), (2, 'other', 0);

ALTER TABLE t_mutation_alias UPDATE v = 1 WHERE (currentDatabase() AS s) != s;
SELECT id, s, v FROM t_mutation_alias ORDER BY id;

ALTER TABLE t_mutation_alias DELETE WHERE (currentDatabase() AS s) != s;
SELECT count() FROM t_mutation_alias;

ALTER TABLE t_mutation_alias DELETE WHERE toYear(now('UTC' AS s)) > 0 AND s != 'UTC';
SELECT count() FROM t_mutation_alias;

DROP TABLE t_mutation_alias;
