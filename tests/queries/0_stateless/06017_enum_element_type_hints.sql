SET optimize_use_implicit_projections = 0;

-- A `Date` at the epoch must match the same `DateTime` with and without partition pruning.
CREATE TABLE prune_array_datetime (k Array(DateTime('UTC')))
ENGINE = MergeTree PARTITION BY cityHash64(k) ORDER BY tuple();
INSERT INTO prune_array_datetime SELECT [toDateTime('1970-01-01 00:00:00', 'UTC')];

SELECT count() FROM prune_array_datetime WHERE k = [toDate('1970-01-01')] SETTINGS use_partition_pruning = 0;
SELECT count() FROM prune_array_datetime WHERE k = [toDate('1970-01-01')] SETTINGS use_partition_pruning = 1;

DROP TABLE prune_array_datetime;

-- `IN` must not truncate the time of day, even next to an `Enum` that needs its name.
WITH [toDate('1970-01-01')] AS d, [toDateTime('1970-01-01 00:00:01', 'UTC')] AS t
SELECT d = t, d IN ([t]), d NOT IN ([t]);

WITH [('a', toDate('1970-01-01'))] AS k, CAST('a' AS Enum8('a' = 1)) AS e
SELECT
    k IN ([(e, toDateTime('1970-01-01 00:00:00', 'UTC'))]),
    k IN ([(e, toDateTime('1970-01-01 00:00:01', 'UTC'))]);

-- Preserve the `Enum` name, padding and `NULL` when the element type is wrapped.
SELECT hex(x[1]), isNull(x[2])
FROM values('x Array(Nullable(FixedString(2)))', [CAST('a' AS Enum8('a' = 1)), NULL]);

-- An `Enum` name that is not exactly a `FixedString` value is not a set member.
WITH [toFixedString('a', 2)] AS k, [CAST('a\0' AS Enum8('a\0' = 1))] AS v
SELECT k = v, k IN (v), k NOT IN (v);

SELECT [toFixedString('ok', 2)] IN ([CAST('active' AS Enum8('active' = 1))]);
SELECT [(toFixedString('ok', 2), 1)] IN ([(CAST('active' AS Enum8('active' = 1)), 1)]);
SELECT [toFixedString('ok', 2)] IN ([CAST('ok' AS Enum8('ok' = 1))]);
