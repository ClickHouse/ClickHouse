-- With `session_timezone`, the `DateTime` literals of each `MODIFY TTL` are rewritten after the preceding commands of the
-- statement are applied to a copy of the metadata. A `RENAME COLUMN` after `MODIFY TTL` is checked against the new `TTL`,
-- as without `session_timezone`: the replaced `TTL`, whose lambda has an argument named like the new column name, does not
-- block it.

SET session_timezone = 'America/Hermosillo';

DROP TABLE IF EXISTS t_rename_after;
DROP TABLE IF EXISTS t_rename_before;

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

DROP TABLE t_rename_after;
DROP TABLE t_rename_before;
