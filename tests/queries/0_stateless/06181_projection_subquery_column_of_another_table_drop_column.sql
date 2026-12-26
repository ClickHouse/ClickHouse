-- https://github.com/ClickHouse/ClickHouse/pull/126018#discussion_r4902637127
-- A column which a subquery of the projection reads from another table is not a dependency of the projection,
-- even if the table of the projection has a column with the same name: dropping that column keeps the projection.

DROP TABLE IF EXISTS projection_subquery_column;
DROP TABLE IF EXISTS projection_subquery_column_src;

CREATE TABLE projection_subquery_column_src (y UInt8) ENGINE = MergeTree ORDER BY y;
INSERT INTO projection_subquery_column_src VALUES (1), (2);

CREATE TABLE projection_subquery_column
(
    x UInt8,
    y UInt8,
    PROJECTION p (SELECT sum(x), countIf(x IN (SELECT y FROM projection_subquery_column_src)))
)
ENGINE = MergeTree ORDER BY x;

INSERT INTO projection_subquery_column VALUES (1, 10), (2, 20);

ALTER TABLE projection_subquery_column DROP COLUMN y SETTINGS alter_sync = 2;

SELECT count() FROM system.projection_parts
WHERE database = currentDatabase() AND table = 'projection_subquery_column' AND active AND name = 'p';
SELECT sum(x) FROM projection_subquery_column SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;

DROP TABLE projection_subquery_column;
DROP TABLE projection_subquery_column_src;
