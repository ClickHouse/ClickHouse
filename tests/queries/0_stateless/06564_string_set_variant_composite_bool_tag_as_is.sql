-- A `Bool` member held in a `Variant` is read as `UInt64` and retagged as `Bool` when converted; the value is
-- unchanged, so a numeric compound alternative holds it as it is and takes precedence over a `String` one.

SET allow_suspicious_variant_types = 1;
DROP TABLE IF EXISTS t;
CREATE TABLE t (v Variant(Array(String), Array(UInt8))) ENGINE = Memory;
INSERT INTO t SELECT CAST([toUInt8(1)], 'Variant(Array(String), Array(UInt8))');
INSERT INTO t SELECT CAST(['true'], 'Variant(Array(String), Array(UInt8))');
SELECT variantType(v) FROM t WHERE (1, v) IN ((1, CAST([true], 'Array(Variant(Bool, String))')));
SELECT variantType(v) FROM t WHERE (1, v) NOT IN ((1, CAST([true], 'Array(Variant(Bool, String))')));
DROP TABLE IF EXISTS tt;
CREATE TABLE tt (v Variant(Tuple(String), Tuple(UInt8))) ENGINE = Memory;
INSERT INTO tt SELECT CAST(tuple(toUInt8(1)), 'Variant(Tuple(String), Tuple(UInt8))');
INSERT INTO tt SELECT CAST(tuple('true'), 'Variant(Tuple(String), Tuple(UInt8))');
SELECT variantType(v) FROM tt WHERE (1, v) IN ((1, CAST(tuple(true), 'Tuple(Variant(Bool, String))')));
SELECT variantType(v) FROM tt WHERE (1, v) NOT IN ((1, CAST(tuple(true), 'Tuple(Variant(Bool, String))')));
DROP TABLE IF EXISTS tm;
CREATE TABLE tm (v Variant(Map(String, String), Map(String, UInt8))) ENGINE = Memory;
INSERT INTO tm SELECT CAST(map('a', toUInt8(1)), 'Variant(Map(String, String), Map(String, UInt8))');
INSERT INTO tm SELECT CAST(map('a', 'true'), 'Variant(Map(String, String), Map(String, UInt8))');
SELECT variantType(v) FROM tm WHERE (1, v) IN ((1, CAST(map('a', true), 'Map(String, Variant(Bool, String))')));
SELECT variantType(v) FROM tm WHERE (1, v) NOT IN ((1, CAST(map('a', true), 'Map(String, Variant(Bool, String))')));
SELECT x, variantType(x) FROM values('x Variant(Array(String), Array(UInt8))', CAST([true], 'Array(Variant(Bool, String))'));
SELECT (1, CAST([toUInt8(5)], 'Variant(Array(String), Array(UInt8))')) IN ((1, CAST([toUInt8(5)], 'Array(Dynamic)'))), (1, CAST(['5'], 'Variant(Array(String), Array(UInt8))')) IN ((1, CAST([toUInt8(5)], 'Array(Dynamic)')));
DROP TABLE t;
DROP TABLE tt;
DROP TABLE tm;
