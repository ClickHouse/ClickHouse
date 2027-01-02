-- A callable alias named `defaultValueOfTypeName` in the default of a column that is not read must not make the
-- default of a missing `Nullable` column lose its type. When the alias is in a default that is read, the default
-- of the missing column keeps its type as well.

DROP TABLE IF EXISTS t_alias_type;

CREATE TABLE t_alias_type (id UInt32) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_alias_type VALUES (1);
ALTER TABLE t_alias_type
    ADD COLUMN n Nullable(String),
    ADD COLUMN d String DEFAULT toTypeName(assumeNotNull(n)),
    ADD COLUMN unrelated UInt32 DEFAULT arraySum(arrayMap((x -> 42) AS defaultValueOfTypeName, [1])),
    ADD COLUMN related String DEFAULT toTypeName(assumeNotNull(n)) || toString(arraySum(arrayMap((x -> 42) AS defaultValueOfTypeName, [1])));

SELECT n, d FROM t_alias_type;
SELECT d FROM t_alias_type;
SELECT d, unrelated FROM t_alias_type;
SELECT related FROM t_alias_type;
SELECT d, related FROM t_alias_type;
SELECT n, d, unrelated, related FROM t_alias_type;

DROP TABLE t_alias_type;
