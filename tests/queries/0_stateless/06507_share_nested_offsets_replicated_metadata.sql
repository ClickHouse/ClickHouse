-- Tags: zookeeper

-- A replicated table takes its new columns from Keeper after an ALTER, and must not lose `share_nested_offsets = 0` with them.

SET flatten_nested = 1;

DROP TABLE IF EXISTS t0;
CREATE TABLE t0 (k UInt64, n Nested(a UInt64, b String))
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t0', 'r1') ORDER BY k SETTINGS share_nested_offsets = 0;

ALTER TABLE t0 ADD COLUMN z UInt64 DEFAULT 7;
ALTER TABLE t0 ADD INDEX i length(n) TYPE minmax; -- { serverError UNKNOWN_IDENTIFIER }
ALTER TABLE t0 ADD PROJECTION p (SELECT k, n ORDER BY k); -- { serverError UNKNOWN_IDENTIFIER }
INSERT INTO t0 (k, `n.a`, `n.b`) VALUES (1, [3, 4], ['x']);
SELECT * FROM t0;

DROP TABLE t0;
