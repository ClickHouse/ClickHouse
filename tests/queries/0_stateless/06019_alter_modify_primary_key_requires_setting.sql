-- Tags: no-shared-merge-tree
-- no-shared-merge-tree: the engine does not support ALTER TABLE ... MODIFY PRIMARY KEY yet

-- ALTER TABLE ... MODIFY PRIMARY KEY is experimental as a whole. It needs the setting also when it repeats the primary key
-- that the table has and starts no new version of the keys: the primary key becomes explicitly defined then,
-- which changes the stored definition of the table.

SET allow_experimental_modify_sorting_key = 0;

DROP TABLE IF EXISTS t_modify_pk_setting;

CREATE TABLE t_modify_pk_setting (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY (a, b);
INSERT INTO t_modify_pk_setting VALUES (1, 2), (3, 4);

ALTER TABLE t_modify_pk_setting MODIFY PRIMARY KEY (a, b); -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_modify_pk_setting MODIFY PRIMARY KEY a; -- { serverError BAD_ARGUMENTS }

SELECT primary_key, sorting_key, position(create_table_query, 'PRIMARY KEY') > 0 AS has_explicit_primary_key
FROM system.tables WHERE database = currentDatabase() AND name = 't_modify_pk_setting';

SET allow_experimental_modify_sorting_key = 1;

ALTER TABLE t_modify_pk_setting MODIFY PRIMARY KEY (a, b);

SELECT primary_key, sorting_key, position(create_table_query, 'PRIMARY KEY') > 0 AS has_explicit_primary_key
FROM system.tables WHERE database = currentDatabase() AND name = 't_modify_pk_setting';
SELECT DISTINCT sorting_key_version FROM system.parts WHERE database = currentDatabase() AND table = 't_modify_pk_setting' AND active;
SELECT a, b FROM t_modify_pk_setting ORDER BY a;

DROP TABLE t_modify_pk_setting;
