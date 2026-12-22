-- https://github.com/ClickHouse/ClickHouse/issues/143976
-- Variant and Dynamic columns can store NULL, so they must be reported as nullable.

DROP TABLE IF EXISTS t_06360;

CREATE TABLE t_06360
(
    v Variant(String, UInt64),
    d Dynamic,
    s String
)
ENGINE = Memory;

INSERT INTO t_06360 (v, d) VALUES (NULL, NULL);
SELECT isNull(v), isNull(d) FROM t_06360;

SELECT name, type, is_nullable
FROM system.columns
WHERE (database = currentDatabase()) AND (table = 't_06360')
ORDER BY name;

SELECT column_name, data_type, is_nullable, IS_NULLABLE
FROM information_schema.columns
WHERE (table_schema = currentDatabase()) AND (table_name = 't_06360')
ORDER BY column_name;

DROP TABLE t_06360;
