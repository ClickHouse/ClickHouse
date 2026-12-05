-- https://github.com/ClickHouse/ClickHouse/pull/126018
-- A lambda parameter or a `WITH` alias named like a column is not a dependency of the projection on that column:
-- dropping the column must keep the projection parts.

DROP TABLE IF EXISTS projection_lambda_parameter;
CREATE TABLE projection_lambda_parameter
(
    arr Array(UInt8),
    y UInt8,
    PROJECTION p (SELECT sum(arraySum(arrayMap(y -> y + 1, arr))))
)
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO projection_lambda_parameter VALUES ([1, 2], 10);

ALTER TABLE projection_lambda_parameter DROP COLUMN y SETTINGS alter_sync = 2;
SELECT count() FROM system.projection_parts
WHERE database = currentDatabase() AND table = 'projection_lambda_parameter' AND active AND name = 'p';
SELECT sum(arraySum(arrayMap(y -> y + 1, arr))) FROM projection_lambda_parameter
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;

DROP TABLE projection_lambda_parameter;

-- The same for an alias of `WITH` named like a column.
DROP TABLE IF EXISTS projection_with_alias;
CREATE TABLE projection_with_alias
(
    arr Array(UInt8),
    y UInt8,
    PROJECTION p (WITH arraySum(arr) AS y SELECT sum(y))
)
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO projection_with_alias VALUES ([1, 2], 10);

ALTER TABLE projection_with_alias DROP COLUMN y SETTINGS alter_sync = 2;
SELECT count() FROM system.projection_parts
WHERE database = currentDatabase() AND table = 'projection_with_alias' AND active AND name = 'p';
SELECT sum(arraySum(arr)) FROM projection_with_alias
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;

DROP TABLE projection_with_alias;

-- A column named `a.b` is not a subcolumn of the column `a`.
DROP TABLE IF EXISTS projection_dotted_column;
CREATE TABLE projection_dotted_column
(
    `a.b` UInt8,
    a UInt8,
    PROJECTION p (SELECT sum(`a.b`))
)
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO projection_dotted_column VALUES (3, 10), (4, 20);

ALTER TABLE projection_dotted_column DROP COLUMN a SETTINGS alter_sync = 2;
SELECT count() FROM system.projection_parts
WHERE database = currentDatabase() AND table = 'projection_dotted_column' AND active AND name = 'p';
-- The values are not checked: Compact parts lose the data of `a.b` on `DROP COLUMN a`,
-- https://github.com/ClickHouse/ClickHouse/issues/135938

DROP TABLE projection_dotted_column;
