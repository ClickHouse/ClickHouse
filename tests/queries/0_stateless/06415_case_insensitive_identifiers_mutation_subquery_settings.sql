-- `enable_case_insensitive_syntax` cannot be changed inside a mutation.

SET allow_nondeterministic_mutations = 1, enable_lightweight_update = 1, mutations_sync = 2;

CREATE TABLE t (k UInt32, Mixed UInt32, s String) ENGINE = MergeTree ORDER BY k
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
INSERT INTO t VALUES (1, 7, 'a');

SELECT '-- rejected';
ALTER TABLE t UPDATE s = 'b' WHERE (SELECT sum(Mixed) FROM t SETTINGS enable_case_insensitive_syntax = 1) > 0; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t UPDATE s = (SELECT toString(sum(Mixed)) FROM t SETTINGS enable_case_insensitive_syntax = 1) WHERE 1; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t DELETE WHERE k IN (SELECT Mixed FROM t SETTINGS enable_case_insensitive_syntax = 1); -- { serverError BAD_ARGUMENTS }
ALTER TABLE t DELETE WHERE k IN (SELECT Mixed FROM t UNION ALL SELECT Mixed + 1 FROM t SETTINGS enable_case_insensitive_syntax = 1); -- { serverError BAD_ARGUMENTS }
ALTER TABLE t DELETE WHERE k IN (SELECT x FROM (SELECT Mixed AS x FROM t SETTINGS enable_case_insensitive_syntax = 1)); -- { serverError BAD_ARGUMENTS }
ALTER TABLE t DELETE WHERE k IN (WITH c AS (SELECT Mixed AS x FROM t SETTINGS enable_case_insensitive_syntax = 1) SELECT x FROM c); -- { serverError BAD_ARGUMENTS }
ALTER TABLE t DELETE WHERE k IN (SELECT x FROM view(SELECT Mixed AS x FROM t SETTINGS enable_case_insensitive_syntax = 1)); -- { serverError BAD_ARGUMENTS }
DELETE FROM t WHERE k IN (SELECT Mixed FROM t SETTINGS enable_case_insensitive_syntax = 1) SETTINGS lightweight_delete_mode = 'alter_update'; -- { serverError BAD_ARGUMENTS }
DELETE FROM t WHERE k IN (SELECT Mixed FROM t SETTINGS enable_case_insensitive_syntax = 1) SETTINGS lightweight_delete_mode = 'lightweight_update_force'; -- { serverError BAD_ARGUMENTS }
UPDATE t SET s = 'b' WHERE (SELECT sum(Mixed) FROM t SETTINGS enable_case_insensitive_syntax = 1) > 0; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t UPDATE s = 'b' WHERE (SELECT sum(Mixed) FROM t SETTINGS enable_case_insensitive_syntax = 1) > 0 SETTINGS alter_update_mode = 'lightweight_force'; -- { serverError BAD_ARGUMENTS }

SELECT '-- rejected with any value, also if the setting is on in the session';
ALTER TABLE t UPDATE s = 'b' WHERE (SELECT sum(Mixed) FROM t SETTINGS enable_case_insensitive_syntax = 0) > 0; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t UPDATE s = 'b' WHERE (SELECT sum(Mixed) FROM t SETTINGS enable_case_insensitive_syntax = DEFAULT) > 0; -- { serverError BAD_ARGUMENTS }
SET enable_case_insensitive_syntax = 1;
ALTER TABLE t UPDATE s = 'b' WHERE (SELECT sum(Mixed) FROM t SETTINGS enable_case_insensitive_syntax = 1) > 0; -- { serverError BAD_ARGUMENTS }
SELECT count() FROM system.mutations WHERE database = currentDatabase();
SELECT * FROM t;

SELECT '-- accepted';
ALTER TABLE t UPDATE s = 'e' WHERE (SELECT sum(Mixed) FROM t SETTINGS max_threads = 1) > 0;
SELECT s FROM t;
ALTER TABLE t UPDATE s = 'f' WHERE (SELECT sum(Mixed) FROM t) > 0 SETTINGS enable_case_insensitive_syntax = 1;
SELECT s FROM t;

SELECT '-- a view keeps its own SETTINGS';
CREATE VIEW v AS SELECT sum(MIXED) AS x FROM t SETTINGS enable_case_insensitive_syntax = 1;
ALTER TABLE t UPDATE s = 'g' WHERE (SELECT x FROM v) > 0;
SELECT s FROM t;

SELECT '-- a storage that runs the mutation in the query';
CREATE TABLE mem (k UInt32, Mixed UInt32) ENGINE = Memory;
INSERT INTO mem VALUES (1, 1);
ALTER TABLE mem DELETE WHERE k IN (SELECT Mixed FROM mem SETTINGS enable_case_insensitive_syntax = 1); -- { serverError BAD_ARGUMENTS }
SELECT * FROM mem;

DROP VIEW v;
DROP TABLE t;
DROP TABLE mem;
