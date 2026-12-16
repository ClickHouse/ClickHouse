-- A column missing in an old part is read from its default expression. When that expression reads a `Set` table
-- with `IN`, the values change without a change of the part or of the metadata, so the partial aggregate cache
-- must not reuse the states warmed before the change of the set.

SET use_partial_aggregate_cache = 1;
SET optimize_aggregation_in_order = 0;
SET max_rows_to_group_by = 0;
SET group_by_overflow_mode = 'throw';

DROP TABLE IF EXISTS t_pac_set_default;
DROP TABLE IF EXISTS t_pac_set_keys;

CREATE TABLE t_pac_set_keys (k UInt64) ENGINE = Set;
INSERT INTO t_pac_set_keys VALUES (1);

CREATE TABLE t_pac_set_default (k UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_pac_set_default VALUES (1), (2);
ALTER TABLE t_pac_set_default ADD COLUMN v UInt8 DEFAULT k IN t_pac_set_keys;

SELECT sum(v) FROM t_pac_set_default;
INSERT INTO t_pac_set_keys VALUES (2);
SELECT sum(v) FROM t_pac_set_default;
SELECT sum(v) FROM t_pac_set_default SETTINGS use_partial_aggregate_cache = 0;

-- The same through another column that the read column depends on.
DROP TABLE t_pac_set_default;
TRUNCATE TABLE t_pac_set_keys;
INSERT INTO t_pac_set_keys VALUES (1);

CREATE TABLE t_pac_set_default (k UInt64) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_pac_set_default VALUES (1), (2);
ALTER TABLE t_pac_set_default ADD COLUMN flag UInt8 DEFAULT k IN t_pac_set_keys;
ALTER TABLE t_pac_set_default ADD COLUMN v UInt64 DEFAULT flag * 10;

SELECT sum(v) FROM t_pac_set_default;
INSERT INTO t_pac_set_keys VALUES (2);
SELECT sum(v) FROM t_pac_set_default;

DROP TABLE t_pac_set_default;
DROP TABLE t_pac_set_keys;
