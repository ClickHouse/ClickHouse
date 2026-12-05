-- The rows that take a column from a frozen default (see `freeze_column_defaults_on_alter`) keep their values until
-- the TTL of the column expires for them. A part that does not store a column has no TTL info for it, so a merge
-- must not take the TTL info of the other parts for the rows of such a part: it calculates the TTL of the column.

SET mutations_sync = 2, alter_sync = 2;

DROP TABLE IF EXISTS t_frozen_ttl;

SELECT '-- A part with expired values of the column is merged with a part that has a frozen default, Wide';

-- `max_bytes_to_merge_at_max_space_in_pool` and `max_number_of_merges_with_ttl_in_pool` keep background merges away.
CREATE TABLE t_frozen_ttl (x UInt8, d DateTime) ENGINE = MergeTree ORDER BY x
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
    max_bytes_to_merge_at_max_space_in_pool = 1, max_number_of_merges_with_ttl_in_pool = 0;

INSERT INTO t_frozen_ttl VALUES (1, '2100-01-01 00:00:00');
ALTER TABLE t_frozen_ttl ADD COLUMN y String DEFAULT 'Hello' TTL d + INTERVAL 1 DAY;
INSERT INTO t_frozen_ttl (x, d, y) VALUES (2, '2000-01-01 00:00:00', 'Stored');
ALTER TABLE t_frozen_ttl MODIFY COLUMN y DEFAULT 'World';
SELECT x, y FROM t_frozen_ttl ORDER BY x;

OPTIMIZE TABLE t_frozen_ttl FINAL;
SELECT x, y FROM t_frozen_ttl ORDER BY x;
SELECT 'parts', countIf(column = 'x'), 'parts that store y', countIf(column = 'y') FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_frozen_ttl' AND active;

SELECT '-- The TTL is calculated for the rows of the frozen default: they expire later';
ALTER TABLE t_frozen_ttl UPDATE d = '2000-01-01 00:00:00' WHERE x = 1;
OPTIMIZE TABLE t_frozen_ttl FINAL;
SELECT x, y FROM t_frozen_ttl ORDER BY x;

DROP TABLE t_frozen_ttl;

SELECT '-- The same in the Compact format';

CREATE TABLE t_frozen_ttl (x UInt8, d DateTime) ENGINE = MergeTree ORDER BY x
SETTINGS min_bytes_for_wide_part = 1000000000, min_rows_for_wide_part = 1000000000,
    max_bytes_to_merge_at_max_space_in_pool = 1, max_number_of_merges_with_ttl_in_pool = 0;

INSERT INTO t_frozen_ttl VALUES (1, '2100-01-01 00:00:00');
ALTER TABLE t_frozen_ttl ADD COLUMN y String DEFAULT 'Hello' TTL d + INTERVAL 1 DAY;
INSERT INTO t_frozen_ttl (x, d, y) VALUES (2, '2000-01-01 00:00:00', 'Stored');
ALTER TABLE t_frozen_ttl MODIFY COLUMN y DEFAULT 'World';

OPTIMIZE TABLE t_frozen_ttl FINAL;
SELECT x, y FROM t_frozen_ttl ORDER BY x;

DROP TABLE t_frozen_ttl;

SELECT '-- The frozen default of the type: the column gets its first default expression';

CREATE TABLE t_frozen_ttl (x UInt8, d DateTime) ENGINE = MergeTree ORDER BY x
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
    max_bytes_to_merge_at_max_space_in_pool = 1, max_number_of_merges_with_ttl_in_pool = 0;

INSERT INTO t_frozen_ttl VALUES (1, '2100-01-01 00:00:00');
ALTER TABLE t_frozen_ttl ADD COLUMN y String TTL d + INTERVAL 1 DAY;
INSERT INTO t_frozen_ttl (x, d, y) VALUES (2, '2000-01-01 00:00:00', 'Stored');
ALTER TABLE t_frozen_ttl MODIFY COLUMN y DEFAULT 'World';

OPTIMIZE TABLE t_frozen_ttl FINAL;
SELECT x, y FROM t_frozen_ttl ORDER BY x;

DROP TABLE t_frozen_ttl;

SELECT '-- A TTL is added to the column without materialization: one merge is enough';

CREATE TABLE t_frozen_ttl (x UInt8, d DateTime) ENGINE = MergeTree ORDER BY x
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
    max_bytes_to_merge_at_max_space_in_pool = 1, max_number_of_merges_with_ttl_in_pool = 0;

INSERT INTO t_frozen_ttl VALUES (1, '2000-01-01 00:00:00'), (2, '2100-01-01 00:00:00');
ALTER TABLE t_frozen_ttl ADD COLUMN y String DEFAULT 'Hello';
ALTER TABLE t_frozen_ttl MODIFY COLUMN y DEFAULT 'World';
ALTER TABLE t_frozen_ttl MODIFY COLUMN y String DEFAULT 'World' TTL d + INTERVAL 1 DAY SETTINGS materialize_ttl_after_modify = 0;
SELECT x, y FROM t_frozen_ttl ORDER BY x;

OPTIMIZE TABLE t_frozen_ttl FINAL;
SELECT x, y FROM t_frozen_ttl ORDER BY x;

DROP TABLE t_frozen_ttl;

SELECT '-- A TTL is added to the column with materialization';

CREATE TABLE t_frozen_ttl (x UInt8, d DateTime) ENGINE = MergeTree ORDER BY x
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
    max_bytes_to_merge_at_max_space_in_pool = 1, max_number_of_merges_with_ttl_in_pool = 0;

INSERT INTO t_frozen_ttl VALUES (1, '2000-01-01 00:00:00'), (2, '2100-01-01 00:00:00');
ALTER TABLE t_frozen_ttl ADD COLUMN y String DEFAULT 'Hello';
ALTER TABLE t_frozen_ttl MODIFY COLUMN y DEFAULT 'World';
ALTER TABLE t_frozen_ttl MODIFY COLUMN y String DEFAULT 'World' TTL d + INTERVAL 1 DAY SETTINGS materialize_ttl_after_modify = 1;
SELECT x, y FROM t_frozen_ttl ORDER BY x;

DROP TABLE t_frozen_ttl;

SELECT '-- All rows of the frozen default are expired: the column is not stored after the merge';

CREATE TABLE t_frozen_ttl (x UInt8, d DateTime) ENGINE = MergeTree ORDER BY x
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
    max_bytes_to_merge_at_max_space_in_pool = 1, max_number_of_merges_with_ttl_in_pool = 0;

INSERT INTO t_frozen_ttl VALUES (1, '2000-01-01 00:00:00'), (2, '2000-01-01 00:00:00');
ALTER TABLE t_frozen_ttl ADD COLUMN y String DEFAULT 'Hello';
ALTER TABLE t_frozen_ttl MODIFY COLUMN y DEFAULT 'World';
ALTER TABLE t_frozen_ttl MODIFY COLUMN y String DEFAULT 'World' TTL d + INTERVAL 1 DAY SETTINGS materialize_ttl_after_modify = 0;
SELECT x, y FROM t_frozen_ttl ORDER BY x;

OPTIMIZE TABLE t_frozen_ttl FINAL;
SELECT x, y FROM t_frozen_ttl ORDER BY x;
SELECT 'parts', countIf(column = 'x'), 'parts that store y', countIf(column = 'y') FROM system.parts_columns
WHERE database = currentDatabase() AND table = 't_frozen_ttl' AND active;

DROP TABLE t_frozen_ttl;
