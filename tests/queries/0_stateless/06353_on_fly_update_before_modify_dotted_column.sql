-- https://github.com/ClickHouse/ClickHouse/issues/143727
-- An on-the-fly UPDATE before a pending MODIFY COLUMN to an Array type replaces the value of a dotted column in a Wide part before it is converted.

DROP TABLE IF EXISTS t_06353;

CREATE TABLE t_06353 (id UInt64, `n.a` String)
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_06353 VALUES (1, 'bad');

SYSTEM STOP MERGES t_06353;

ALTER TABLE t_06353 UPDATE `n.a` = toString(['a', 'b']) WHERE 1 SETTINGS mutations_sync = 0, alter_sync = 0;
ALTER TABLE t_06353 MODIFY COLUMN `n.a` Array(String) SETTINGS mutations_sync = 0, alter_sync = 0;

SELECT `n.a` FROM t_06353 SETTINGS apply_mutations_on_fly = 1;

DROP TABLE t_06353;
