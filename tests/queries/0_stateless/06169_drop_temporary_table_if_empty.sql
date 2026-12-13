CREATE TEMPORARY TABLE tmp_drop_if_empty (x UInt64) ENGINE = Memory;
INSERT INTO tmp_drop_if_empty VALUES (42);

DROP TEMPORARY TABLE IF EMPTY tmp_drop_if_empty; -- { serverError TABLE_NOT_EMPTY }
SELECT x FROM tmp_drop_if_empty;

-- Without TEMPORARY the name also resolves to the session table.
DROP TABLE IF EMPTY tmp_drop_if_empty; -- { serverError TABLE_NOT_EMPTY }
SELECT x FROM tmp_drop_if_empty;

TRUNCATE TABLE tmp_drop_if_empty;
DROP TEMPORARY TABLE IF EMPTY tmp_drop_if_empty;
EXISTS TEMPORARY TABLE tmp_drop_if_empty;
