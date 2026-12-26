DROP TABLE IF EXISTS t_granule;

-- The virtual granule number is not available when building a projection during INSERT.
CREATE TABLE t_granule (k UInt64, PROJECTION p (SELECT k, _part_granule_offset ORDER BY k))
ENGINE = MergeTree ORDER BY k; -- { serverError INCORRECT_QUERY }

CREATE TABLE t_granule (k UInt64) ENGINE = MergeTree ORDER BY k;
ALTER TABLE t_granule ADD PROJECTION p (SELECT k, _part_granule_offset + 1 AS g ORDER BY k); -- { serverError INCORRECT_QUERY }
INSERT INTO t_granule VALUES (1);
SELECT k, _part_granule_offset FROM t_granule;
DROP TABLE t_granule;

-- A physical column of the same name is available in the insert block.
CREATE TABLE t_granule (k UInt64, _part_granule_offset UInt64, PROJECTION p (SELECT k, _part_granule_offset ORDER BY k))
ENGINE = MergeTree ORDER BY k SETTINGS allow_reserved_column_names = 1;
INSERT INTO t_granule VALUES (1, 42);
SELECT k, _part_granule_offset FROM t_granule;
DROP TABLE t_granule;
