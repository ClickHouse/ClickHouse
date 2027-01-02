-- Tags: zookeeper, no-shared-merge-tree
-- no-shared-merge-tree: the engine does not support ALTER TABLE ... MODIFY PRIMARY KEY yet

-- An alias is not allowed in the primary key, as in the other keys: the definition is stored in the metadata
-- and read back with a parser that does not take aliases.

SET allow_experimental_modify_sorting_key = 1;

DROP TABLE IF EXISTS t_modify_pk_alias;
DROP TABLE IF EXISTS t_modify_pk_alias_r SYNC;
DROP TABLE IF EXISTS t_modify_pk_alias_previous;

CREATE TABLE t_modify_pk_alias (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY (a, b);
ALTER TABLE t_modify_pk_alias MODIFY PRIMARY KEY (a AS b); -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_modify_pk_alias MODIFY PRIMARY KEY (a AS c, b); -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_modify_pk_alias MODIFY PRIMARY KEY a, MODIFY ORDER BY (a, b AS c); -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_modify_pk_alias MODIFY PRIMARY KEY a;
SELECT primary_key, sorting_key FROM system.tables WHERE database = currentDatabase() AND name = 't_modify_pk_alias';

SELECT '-- the query is refused before the metadata of a replicated table is changed';
CREATE TABLE t_modify_pk_alias_r (a UInt64, b UInt64)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_modify_pk_alias_r', 'r1') ORDER BY (a, b);
ALTER TABLE t_modify_pk_alias_r MODIFY PRIMARY KEY (a AS b) SETTINGS alter_sync = 0; -- { serverError BAD_ARGUMENTS }
SELECT count() FROM system.replication_queue WHERE database = currentDatabase() AND table = 't_modify_pk_alias_r';
ALTER TABLE t_modify_pk_alias_r MODIFY PRIMARY KEY a;
SELECT primary_key, sorting_key FROM system.tables WHERE database = currentDatabase() AND name = 't_modify_pk_alias_r';

SELECT '-- nor in the previous keys of a table that is created';
CREATE TABLE t_modify_pk_alias_previous (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY b PREVIOUS PRIMARY KEY (a AS c) ORDER BY (a, b); -- { serverError BAD_ARGUMENTS }

DROP TABLE t_modify_pk_alias;
DROP TABLE t_modify_pk_alias_r SYNC;
