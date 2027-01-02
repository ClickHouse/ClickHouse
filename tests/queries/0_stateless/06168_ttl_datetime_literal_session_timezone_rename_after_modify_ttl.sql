-- With `session_timezone`, the `DateTime` literals of each `MODIFY TTL` are rewritten after the preceding commands of the
-- statement are applied to a copy of the metadata. A `RENAME COLUMN` after `MODIFY TTL` is checked against the new `TTL`,
-- as without `session_timezone`: the replaced `TTL`, whose lambda has an argument named like the new column name, does not
-- block it. Nor does an index or a constraint that a preceding command of the statement drops.

SET session_timezone = 'America/Hermosillo';

DROP TABLE IF EXISTS t_rename_after;
DROP TABLE IF EXISTS t_rename_before;
DROP TABLE IF EXISTS t_drop_index;
DROP TABLE IF EXISTS t_drop_constraint;

CREATE TABLE t_rename_after (a UInt64, b UInt64, c UInt64, d DateTime) ENGINE = MergeTree ORDER BY a
    TTL d + INTERVAL 1 DAY GROUP BY a SET b = max(arraySum(arrayMap(x -> x + c, [1]))), c = max(c);
ALTER TABLE t_rename_after
    (MODIFY TTL d + INTERVAL 1 DAY GROUP BY a SET b = max(c), c = max(c), d + INTERVAL 2 DAY DELETE WHERE d = '2000-01-01 00:00:00'),
    (RENAME COLUMN c TO x);
SELECT extract(create_table_query, 'TTL (.*) SETTINGS') FROM system.tables WHERE database = currentDatabase() AND name = 't_rename_after';

-- A rename before `MODIFY TTL` is checked against the replaced `TTL`, as without `session_timezone`.
CREATE TABLE t_rename_before (a UInt64, b UInt64, c UInt64, d DateTime) ENGINE = MergeTree ORDER BY a
    TTL d + INTERVAL 1 DAY GROUP BY a SET b = max(arraySum(arrayMap(x -> x + c, [1]))), c = max(c);
ALTER TABLE t_rename_before
    (RENAME COLUMN c TO x),
    (MODIFY TTL d + INTERVAL 1 DAY GROUP BY a SET b = max(x), x = max(x)); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

-- The index and the constraint dropped before the rename do not block it.
CREATE TABLE t_drop_index (id UInt64, c UInt64, d DateTime, INDEX idx arraySum(arrayMap(x -> x + c, [1])) TYPE minmax GRANULARITY 1)
    ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_drop_index DROP INDEX idx, RENAME COLUMN c TO x, MODIFY TTL d + INTERVAL 1 DAY DELETE WHERE d = '2000-01-01 00:00:00';
SELECT extract(create_table_query, 'TTL (.*) SETTINGS') FROM system.tables WHERE database = currentDatabase() AND name = 't_drop_index';
SELECT count() FROM system.data_skipping_indices WHERE database = currentDatabase() AND table = 't_drop_index';

CREATE TABLE t_drop_constraint (id UInt64, c UInt64, d DateTime, CONSTRAINT chk CHECK arrayExists(x -> x + c > 0, [1]))
    ENGINE = MergeTree ORDER BY id;
ALTER TABLE t_drop_constraint DROP CONSTRAINT chk, RENAME COLUMN c TO x, MODIFY TTL d + INTERVAL 1 DAY;
SELECT name FROM system.columns WHERE database = currentDatabase() AND table = 't_drop_constraint' ORDER BY name;

-- An explicit `ADD STATISTICS` of statistics that the table has implicitly is applied as by the storage: it replaces them.
SET allow_statistics = 1;
CREATE TABLE t_implicit_statistics (id UInt64, c UInt64, d DateTime) ENGINE = MergeTree ORDER BY id
    SETTINGS auto_statistics_types = 'basic';
ALTER TABLE t_implicit_statistics
    (ADD STATISTICS c TYPE basic),
    (MODIFY TTL d + INTERVAL 1 DAY DELETE WHERE d = '2000-01-01 00:00:00');
SELECT extract(create_table_query, 'TTL (.*) SETTINGS'), extract(create_table_query, '`c` UInt64 (STATISTICS\\([a-z]+\\))')
FROM system.tables WHERE database = currentDatabase() AND name = 't_implicit_statistics';

DROP TABLE t_rename_after;
DROP TABLE t_rename_before;
DROP TABLE t_drop_index;
DROP TABLE t_drop_constraint;
DROP TABLE t_implicit_statistics;
