-- With `data_type_default_nullable`, a column whose type cannot be inside `Nullable`, or a `SimpleAggregateFunction`,
-- keeps the declared type.

SET data_type_default_nullable = 1, flatten_nested = 1;

DROP TABLE IF EXISTS t_keep;
DROP TABLE IF EXISTS t_keep_error;
DROP TABLE IF EXISTS t_keep_saf_merge;

CREATE TABLE t_keep
(
    k UInt32 NOT NULL,
    i UInt8,
    t Tuple(UInt8),
    a Array(UInt8),
    lc LowCardinality(String),
    lcn LowCardinality(Nullable(String)),
    m Map(String, UInt64),
    af AggregateFunction(sum, UInt64),
    saf SimpleAggregateFunction(sum, UInt64),
    v Variant(UInt8, String),
    d Dynamic,
    n Nested(x UInt8),
    td DEFAULT [1, 2],
    lcd LowCardinality(String) DEFAULT NULL
) ENGINE = MergeTree ORDER BY k;
SELECT name, type FROM system.columns WHERE database = currentDatabase() AND table = 't_keep' ORDER BY position;

-- An explicit `NULL` or `Nullable` is still an error for such a type.
CREATE TABLE t_keep_error (k UInt32 NOT NULL, a Array(UInt8) NULL) ENGINE = Memory; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
CREATE TABLE t_keep_error (k UInt32 NOT NULL, a Nullable(Array(UInt8))) ENGINE = Memory; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

SELECT 'alter';
ALTER TABLE t_keep ADD COLUMN a2 Array(String), ADD COLUMN lc2 LowCardinality(String), ADD COLUMN saf2 SimpleAggregateFunction(max, UInt64), ADD COLUMN i2 UInt8;
-- As with the setting off, a `NULL` default does not fit a `SimpleAggregateFunction` column.
ALTER TABLE t_keep ADD COLUMN saf3 SimpleAggregateFunction(max, UInt64) DEFAULT NULL; -- { serverError CANNOT_CONVERT_TYPE }
ALTER TABLE t_keep MODIFY COLUMN a Array(UInt16);
ALTER TABLE t_keep MODIFY COLUMN saf SimpleAggregateFunction(sum, UInt64) COMMENT 'c';
SELECT name, type FROM system.columns WHERE database = currentDatabase() AND table = 't_keep' AND name IN ('a', 'saf', 'a2', 'lc2', 'saf2', 'i2') ORDER BY position;

SELECT 'aggregating merge';
CREATE TABLE t_keep_saf_merge (k UInt32 NOT NULL, s SimpleAggregateFunction(sum, UInt64)) ENGINE = AggregatingMergeTree ORDER BY k;
INSERT INTO t_keep_saf_merge VALUES (1, 10);
INSERT INTO t_keep_saf_merge VALUES (1, 20);
OPTIMIZE TABLE t_keep_saf_merge FINAL;
SELECT k, s, toTypeName(s) FROM t_keep_saf_merge;

SELECT 'table function structure';
SELECT a, toTypeName(a) FROM format(JSONEachRow, 'a Array(UInt8)', '{"a":[1,2]}');

DROP TABLE t_keep;
DROP TABLE t_keep_saf_merge;
