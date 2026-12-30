-- Tags: no-replicated-database
-- no-replicated-database: a refreshable view with a non-replicated target is refused on a Replicated database

-- A materialized view with a top-level `UNION ALL` runs every `SELECT` on INSERT, like the same union in a subquery.

DROP VIEW IF EXISTS rmv_read;
DROP VIEW IF EXISTS rmv_append;
DROP VIEW IF EXISTS mv_next;
DROP VIEW IF EXISTS mv_bad;
DROP VIEW IF EXISTS mv_no_table;
DROP VIEW IF EXISTS mv_wrapped;
DROP VIEW IF EXISTS mv_three;
DROP VIEW IF EXISTS mv_two;
DROP TABLE IF EXISTS dst_refresh;
DROP TABLE IF EXISTS dst_next;
DROP TABLE IF EXISTS dst;
DROP TABLE IF EXISTS other;
DROP TABLE IF EXISTS src;

CREATE TABLE src (x UInt64, y UInt64) ENGINE = MergeTree ORDER BY x;
CREATE TABLE other (x UInt64) ENGINE = MergeTree ORDER BY x;
CREATE TABLE dst (view String, part String, x UInt64) ENGINE = MergeTree ORDER BY x;
CREATE TABLE dst_next (part String, x UInt64) ENGINE = MergeTree ORDER BY x;
CREATE TABLE dst_refresh (part String, x UInt64) ENGINE = MergeTree ORDER BY x;
INSERT INTO other VALUES (100), (200);

CREATE MATERIALIZED VIEW mv_two TO dst AS
SELECT 'two' AS view, 'first' AS part, x FROM src
UNION ALL
SELECT 'two', 'second', y FROM src;

CREATE MATERIALIZED VIEW mv_three TO dst AS
SELECT 'three' AS view, 'first' AS part, x FROM src
UNION ALL
(SELECT 'three', 'settings', ifNull(sum(x), 7) FROM src WHERE x > 1000 SETTINGS aggregate_functions_null_for_empty = 1)
UNION ALL
SELECT 'three', 'other', x FROM other;

CREATE MATERIALIZED VIEW mv_wrapped TO dst AS
SELECT * FROM
(
    SELECT 'wrapped' AS view, 'first' AS part, x FROM src
    UNION ALL
    (SELECT 'wrapped', 'settings', ifNull(sum(x), 7) FROM src WHERE x > 1000 SETTINGS aggregate_functions_null_for_empty = 1)
    UNION ALL
    SELECT 'wrapped', 'other', x FROM other
);

CREATE MATERIALIZED VIEW mv_no_table TO dst AS
SELECT 'no table' AS view, 'first' AS part, x FROM src
UNION ALL
SELECT 'no table', 'constant', 5
UNION ALL
SELECT 'no table', 'last', y FROM src;

CREATE MATERIALIZED VIEW mv_next TO dst_next AS
SELECT part, x FROM dst WHERE view = 'two'
UNION ALL
SELECT 'next ' || part, x + 1000 FROM dst WHERE view = 'two';

-- Refreshable views: one appends to the source, one reads the union view.
CREATE MATERIALIZED VIEW rmv_append REFRESH AFTER 1 YEAR APPEND TO src EMPTY AS SELECT 3::UInt64 AS x, 30::UInt64 AS y;
CREATE MATERIALIZED VIEW rmv_read REFRESH AFTER 1 YEAR APPEND TO dst_refresh EMPTY AS SELECT part, x FROM mv_two WHERE view = 'two';

INSERT INTO src VALUES (1, 10);
DETACH TABLE mv_three SYNC;
ATTACH TABLE mv_three;
INSERT INTO src VALUES (2, 20);
SYSTEM REFRESH VIEW rmv_append;
SYSTEM WAIT VIEW rmv_append;
SYSTEM REFRESH VIEW rmv_read;
SYSTEM WAIT VIEW rmv_read;

SELECT view, part, arraySort(groupArray(x)) FROM dst GROUP BY ALL ORDER BY ALL;
SELECT part, arraySort(groupArray(x)) FROM dst_next GROUP BY ALL ORDER BY ALL;
SELECT part, arraySort(groupArray(x)) FROM dst_refresh GROUP BY ALL ORDER BY ALL;
SELECT name, parameterized_view_parameters FROM system.tables WHERE database = currentDatabase() AND name = 'mv_three';

-- Only later `SELECT`s of `mv_two` and `mv_no_table` read `y`.
ALTER TABLE src DROP COLUMN y; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

-- A `SELECT` after one without `FROM` is checked too.
CREATE MATERIALIZED VIEW mv_bad TO dst AS
SELECT 'bad' AS view, 'first' AS part, x FROM src
UNION ALL
SELECT 'bad', 'constant', 5
UNION ALL
SELECT 'bad', 'last', x FROM src PREWHERE x > 0; -- { serverError QUERY_IS_NOT_SUPPORTED_IN_MATERIALIZED_VIEW }

ALTER TABLE mv_two MODIFY QUERY
SELECT 'bad' AS view, 'first' AS part, x FROM src
UNION ALL
SELECT 'bad', 'constant', 5
UNION ALL
SELECT 'bad', 'last', x FROM src PREWHERE x > 0; -- { serverError QUERY_IS_NOT_SUPPORTED_IN_MATERIALIZED_VIEW }

DROP VIEW rmv_read;
DROP VIEW rmv_append;
DROP VIEW mv_next;
DROP VIEW mv_no_table;
DROP VIEW mv_wrapped;
DROP VIEW mv_three;
DROP VIEW mv_two;
DROP TABLE dst_refresh;
DROP TABLE dst_next;
DROP TABLE dst;
DROP TABLE other;
DROP TABLE src;
