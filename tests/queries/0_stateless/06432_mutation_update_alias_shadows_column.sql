-- An alias in the command with the name of the updated column must not replace the value
-- of the rows the command does not match.

SET mutations_sync = 2;

DROP TABLE IF EXISTS t_update_alias;
DROP TABLE IF EXISTS t_update_alias_memory;

CREATE TABLE t_update_alias (n UInt64, v UInt64) ENGINE = MergeTree ORDER BY n;

INSERT INTO t_update_alias VALUES (1, 100), (2, 200), (3, 300);
ALTER TABLE t_update_alias UPDATE v = 99 WHERE (n AS v) = 1;
SELECT n, v FROM t_update_alias ORDER BY n;

ALTER TABLE t_update_alias UPDATE v = (n AS v) + 10 WHERE n = 2;
SELECT n, v FROM t_update_alias ORDER BY n;

DELETE FROM t_update_alias WHERE (toInt64(n) - 2 AS _row_exists) = -1;
SELECT n, v FROM t_update_alias ORDER BY n;

CREATE TABLE t_update_alias_memory (n UInt64, v UInt64) ENGINE = Memory;

INSERT INTO t_update_alias_memory VALUES (1, 100), (2, 200), (3, 300);
ALTER TABLE t_update_alias_memory UPDATE v = 99 WHERE (n AS v) = 1;
SELECT n, v FROM t_update_alias_memory ORDER BY n;

DROP TABLE t_update_alias;
DROP TABLE t_update_alias_memory;
