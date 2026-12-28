-- Tags: no-replicated-database
-- no-replicated-database: a Replicated database does not allow a comment and another change in one ALTER.

-- A later command of the same ALTER that changes only the comment leaves the column ALIAS, so no data is converted.

DROP TABLE IF EXISTS t_alias_comment;

CREATE TABLE t_alias_comment (a Int32, b Int32, c Int32) ENGINE = MergeTree ORDER BY a;
INSERT INTO t_alias_comment VALUES (1, 10, 20);
ALTER TABLE t_alias_comment MODIFY COLUMN b Int64 ALIAS a + 100, MODIFY COLUMN b COMMENT 'x', MODIFY COLUMN c Int64 ALIAS a + 200, COMMENT COLUMN c 'y';
SELECT name, type, default_kind, comment FROM system.columns WHERE database = currentDatabase() AND table = 't_alias_comment' ORDER BY position;
SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 't_alias_comment';
SELECT a, b, c FROM t_alias_comment;

DROP TABLE t_alias_comment;
