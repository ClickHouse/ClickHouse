-- https://github.com/ClickHouse/ClickHouse/pull/126018#discussion_r4902715853
-- A projection whose query reads no column of the table reads one column only to count the rows.
-- The stored data does not depend on this column: dropping it keeps the projection.

DROP TABLE IF EXISTS projection_count_drop_column;

CREATE TABLE projection_count_drop_column (a UInt8, b UInt64, PROJECTION p (SELECT count()))
ENGINE = MergeTree ORDER BY tuple();

INSERT INTO projection_count_drop_column VALUES (1, 10), (2, 20);

ALTER TABLE projection_count_drop_column DROP COLUMN a SETTINGS alter_sync = 2;

SELECT count() FROM system.projection_parts
WHERE database = currentDatabase() AND table = 'projection_count_drop_column' AND active AND name = 'p';
SELECT count() FROM projection_count_drop_column
SETTINGS optimize_use_projections = 1, optimize_trivial_count_query = 0, optimize_use_implicit_projections = 0,
    force_optimize_projection = 1, force_optimize_projection_name = 'p';

DROP TABLE projection_count_drop_column;
