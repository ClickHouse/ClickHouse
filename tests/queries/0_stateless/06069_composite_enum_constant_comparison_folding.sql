-- https://github.com/ClickHouse/ClickHouse/issues/138543
-- An element of a Tuple, Array or Map constant is converted with its own type, so an Enum becomes its name.

SET enable_analyzer = 1;

SELECT count() FROM values('s Tuple(String)', tuple('z'))
WHERE s = tuple(CAST('z', 'Enum8(''z'' = 1, ''a'' = 2)')) AND s = tuple('z')
SETTINGS optimize_redundant_comparisons = 0;

SELECT count() FROM values('s Tuple(String)', tuple('z'))
WHERE s = tuple(CAST('z', 'Enum8(''z'' = 1, ''a'' = 2)')) AND s = tuple('z')
SETTINGS optimize_redundant_comparisons = 1;

SELECT count() FROM values('s Tuple(String, String)', ('z', 'a'))
WHERE s = tuple(CAST('z', 'Enum8(''z'' = 1, ''a'' = 2)'), 'a') AND s = ('z', 'a');

SELECT count() FROM values('s Array(String)', ['z'])
WHERE s = [CAST('z', 'Enum8(''z'' = 1, ''a'' = 2)')] AND s = ['z'];

SELECT count() FROM values('s Map(String, String)', map('z', 'z'))
WHERE s = map('z', CAST('z', 'Enum8(''z'' = 1, ''a'' = 2)')) AND s = map('z', 'z');

SELECT count() FROM values('s Tuple(String)', tuple('z'))
WHERE s = tuple(CAST('a', 'Enum8(''z'' = 1, ''a'' = 2)')) AND s = tuple('z');

-- A Nullable tuple inside an array keeps its Enum element hint.
SELECT count() FROM values('s Array(Tuple(String))', [tuple('z')])
WHERE s = [toNullable(tuple(CAST('z' AS Enum8('z' = 1))))] AND s = [tuple('z')]
SETTINGS optimize_redundant_comparisons = 0;

-- A nested tuple with an Enum still has its UInt8 sibling normalized to Bool.
SELECT toUInt8(a.1.2), a.1.2 = true
FROM values('a Tuple(Tuple(Enum8(''z'' = 1), Bool), UInt16)',
            ((CAST('z' AS Enum8('z' = 1)), toUInt8(2)), toUInt8(1)));

-- The same normalization when the hint equals the target type.
SELECT toUInt8(t.2), t.2 = true
FROM (SELECT CAST(tuple(CAST('z' AS Enum8('z' = 1)), toUInt8(2)) AS Tuple(Enum8('z' = 1), Bool)) AS t);

SELECT toUInt8(t[1].2), t[1].2 = true
FROM (SELECT CAST([tuple(CAST('z' AS Enum8('z' = 1)), toUInt8(2))] AS Array(Tuple(Enum8('z' = 1), Bool))) AS t);

SELECT toUInt8(t['k'].2), t['k'].2 = true
FROM (SELECT CAST(map('k', tuple(CAST('z' AS Enum8('z' = 1)), toUInt8(2))) AS Map(String, Tuple(Enum8('z' = 1), Bool))) AS t);

DROP TABLE IF EXISTS t_composite_enum_bool;
CREATE TABLE t_composite_enum_bool (t Tuple(Enum8('z' = 1), Bool)) ENGINE = Memory;
INSERT INTO t_composite_enum_bool VALUES ((CAST('z' AS Enum8('z' = 1)), toUInt8(2)));
SELECT toUInt8(t.2), t.2 = true FROM t_composite_enum_bool;
DROP TABLE t_composite_enum_bool;

-- The same when the target is a Nullable tuple.
SELECT toUInt8(a[1].2), a[1].2 = true
FROM values('a Array(Nullable(Tuple(Enum8(''z'' = 1), Bool)))',
            [tuple(CAST('z' AS Enum8('z' = 1)), toUInt8(2))]);

SELECT toUInt8(a['k'].2), a['k'].2 = true
FROM values('a Map(String, Nullable(Tuple(Enum8(''z'' = 1), Bool)))',
            map('k', tuple(CAST('z' AS Enum8('z' = 1)), toUInt8(2))));

DROP TABLE IF EXISTS t_composite_enum_bool_nullable;
CREATE TABLE t_composite_enum_bool_nullable (t Nullable(Tuple(Enum8('z' = 1), Bool))) ENGINE = Memory;
INSERT INTO t_composite_enum_bool_nullable VALUES ((CAST('z' AS Enum8('z' = 1)), toUInt8(2)));
SELECT toUInt8(t.2), t.2 = true FROM t_composite_enum_bool_nullable;
DROP TABLE t_composite_enum_bool_nullable;

-- An already typed sibling of an Enum element is kept as it is.
DROP TABLE IF EXISTS t_composite_enum_datetime64;
CREATE TABLE t_composite_enum_datetime64
(
    v Tuple(Enum8('z' = 1), DateTime64(0, 'America/New_York')),
    a Array(Tuple(Enum8('z' = 1), DateTime64(0, 'America/New_York'))),
    m Map(String, Tuple(Enum8('z' = 1), DateTime64(0, 'America/New_York'))),
    l Tuple(Enum8('z' = 1), DateTime64(0, 'America/Los_Angeles'))
) ENGINE = Memory;
INSERT INTO t_composite_enum_datetime64 SETTINGS input_format_values_deduce_templates_of_expressions = 0 VALUES
    ((CAST('z' AS Enum8('z' = 1)), toDateTime64('9999-12-31 23:59:59', 0, 'America/New_York')),
     [(CAST('z' AS Enum8('z' = 1)), toDateTime64('9999-12-31 23:59:59', 0, 'America/New_York'))],
     map('k', (CAST('z' AS Enum8('z' = 1)), toDateTime64('9999-12-31 23:59:59', 0, 'America/New_York'))),
     (CAST('z' AS Enum8('z' = 1)), toDateTime64('9999-12-31 23:59:59', 0, 'America/New_York')));
SELECT v.2, a[1].2, m['k'].2, l.2 FROM t_composite_enum_datetime64;
DROP TABLE t_composite_enum_datetime64;
