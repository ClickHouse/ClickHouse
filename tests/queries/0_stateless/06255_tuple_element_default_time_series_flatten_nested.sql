-- Tags: no-replicated-database
-- Tag no-replicated-database: `DatabaseReplicated::dropTable` does not drop `TimeSeries` inner tables synchronously.

-- A `DEFAULT` expression inside a `Tuple` data type of an inner column of a `TimeSeries` table may reference an element
-- of a `Nested` column, which is an independent column when `flatten_nested` is on.

SET allow_experimental_time_series_table = 1;
DROP TABLE IF EXISTS ts_flatten_nested;

SET flatten_nested = 1;
CREATE TABLE ts_flatten_nested ENGINE = TimeSeries SETTINGS version = 10
TAGS INNER COLUMNS
(
    `c.n` Nested(a UInt8),
    c Tuple(n Tuple(a Array(UInt8)), b Array(UInt8) DEFAULT `c.n.a`)
)
TAGS INNER ENGINE = Memory;
SELECT 'created';
DROP TABLE ts_flatten_nested;

-- Without flattening, `c.n.a` is a subcolumn, which may belong to the column `c` itself.
SET flatten_nested = 0;
CREATE TABLE ts_flatten_nested ENGINE = TimeSeries SETTINGS version = 10
TAGS INNER COLUMNS
(
    `c.n` Nested(a UInt8),
    c Tuple(n Tuple(a Array(UInt8)), b Array(UInt8) DEFAULT `c.n.a`)
)
TAGS INNER ENGINE = Memory; -- { serverError BAD_ARGUMENTS }
