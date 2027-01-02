-- https://github.com/ClickHouse/ClickHouse/issues/143357
-- Tuples of the same size without a common type get the common type of each element,
-- so only the elements without a common type become a Variant.

SET use_variant_as_common_type = 1;
SET print_pretty_type_names = 0;

SELECT '-- literal and array';
SELECT toTypeName([(1, 2), (3, '4')]), [(1, 2), (3, '4')];
SELECT toTypeName(array((1, 2), (3, toString(number)))), array((1, 2), (3, toString(number))) FROM numbers(2);

SELECT '-- functions';
SELECT toTypeName(if(number = 0, (1, 2), (3, toString(number)))), if(number = 0, (1, 2), (3, toString(number))) FROM numbers(2);
SELECT toTypeName(multiIf(number = 0, (1, 2), number = 1, ('a', 3), (toDate('2020-01-01'), 4))),
    multiIf(number = 0, (1, 2), number = 1, ('a', 3), (toDate('2020-01-01'), 4)) FROM numbers(3);
SELECT toTypeName(CASE number WHEN 0 THEN (1, 2) WHEN 1 THEN (3, '4') ELSE (5, 6) END),
    CASE number WHEN 0 THEN (1, 2) WHEN 1 THEN (3, '4') ELSE (5, 6) END FROM numbers(3);
SELECT toTypeName(map('a', (1, 2), 'b', (3, '4'))), map('a', (1, 2), 'b', (3, '4'));
SELECT toTypeName(coalesce(if(number = 0, NULL, (1, 2)), (3, '4'))), coalesce(if(number = 0, NULL, (1, 2)), (3, '4')) FROM numbers(2);
SELECT toTypeName(ifNull(if(number = 0, NULL, (1, 2)), (3, '4'))), ifNull(if(number = 0, NULL, (1, 2)), (3, '4')) FROM numbers(2);

SELECT '-- nested, named, NULL';
SELECT toTypeName([((1, 2), 'a'), ((3, '4'), 'b')]), [((1, 2), 'a'), ((3, '4'), 'b')];
SELECT toTypeName([CAST((1, 2), 'Tuple(a UInt8, b UInt8)'), CAST((3, '4'), 'Tuple(a UInt8, b String)')]),
    [CAST((1, 2), 'Tuple(a UInt8, b UInt8)'), CAST((3, '4'), 'Tuple(a UInt8, b String)')];
SELECT toTypeName([(1, 2), NULL, (3, '4')]), [(1, 2), NULL, (3, '4')];

SELECT '-- unchanged';
SELECT toTypeName([(1, 2), (3, '4', 5)]);
SELECT toTypeName([(1, 2), 'x']);
SELECT toTypeName([(1, 2), (300, 4)]);

SELECT '-- allow_lossy_numeric_supertype applies to the top-level types only';
SELECT toTypeName(map('k', tuple(toUInt64(1)), 'f', tuple(0.0))) SETTINGS allow_lossy_numeric_supertype = 1;
SELECT map('k', tuple(k), 'f', tuple(0.0)) AS m, count() AS c FROM values('k UInt64', 9007199254740992, 9007199254740993, 9007199254740993) GROUP BY m ORDER BY c SETTINGS allow_lossy_numeric_supertype = 1, optimize_injective_functions_in_group_by = 1, allow_suspicious_types_in_group_by = 1;
SELECT map('k', tuple(k), 'f', tuple(0.0)) AS m, count() AS c FROM values('k UInt64', 9007199254740992, 9007199254740993, 9007199254740993) GROUP BY m ORDER BY c SETTINGS allow_lossy_numeric_supertype = 1, optimize_injective_functions_in_group_by = 0, allow_suspicious_types_in_group_by = 1;

SELECT '-- UNION ALL';
SELECT toTypeName(x), x FROM (SELECT (1, 2) AS x UNION ALL SELECT (3, 'x')) ORDER BY tupleElement(x, 1);

SELECT '-- Merge';
DROP TABLE IF EXISTS tvc_merge;
DROP TABLE IF EXISTS tvc_m1;
DROP TABLE IF EXISTS tvc_m2;
DROP TABLE IF EXISTS tvc_s1;
DROP TABLE IF EXISTS tvc_s2;
DROP TABLE IF EXISTS tvc_s3;
DROP TABLE IF EXISTS tvc_n1;
DROP TABLE IF EXISTS tvc_n2;
DROP TABLE IF EXISTS tvc_n3;

CREATE TABLE tvc_m1 (x Tuple(a UInt64, b Tuple(c UInt64, d String))) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE tvc_m2 (x Tuple(a UInt64, b Tuple(c String, d String))) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO tvc_m1 VALUES ((1, (10, 'd1')));
INSERT INTO tvc_m2 VALUES ((2, ('twenty', 'd2')));

SELECT toTypeName(x) FROM merge(currentDatabase(), '^tvc_m[12]$') LIMIT 1;
SELECT x, x.b.c FROM merge(currentDatabase(), '^tvc_m[12]$') ORDER BY x.a;
CREATE TABLE tvc_merge ENGINE = Merge(currentDatabase(), '^tvc_m[12]$');
SELECT toTypeName(x) FROM tvc_merge LIMIT 1;
SELECT x.b.c, x.b.d FROM tvc_merge ORDER BY x.a;

-- Every table can be cast to the common type of all of them.
CREATE TABLE tvc_s1 (id UInt8, x Tuple(UInt8, UInt8)) ENGINE = MergeTree ORDER BY id;
CREATE TABLE tvc_s2 (id UInt8, x Tuple(UInt8, String)) ENGINE = MergeTree ORDER BY id;
CREATE TABLE tvc_s3 (id UInt8, x Tuple(UInt8, UInt8, UInt8)) ENGINE = MergeTree ORDER BY id;
INSERT INTO tvc_s1 VALUES (1, (1, 2));
INSERT INTO tvc_s2 VALUES (2, (3, '4'));
INSERT INTO tvc_s3 VALUES (3, (5, 6, 7));
SELECT toTypeName(x) FROM merge(currentDatabase(), '^tvc_s[123]$') LIMIT 1;
SELECT id, x FROM merge(currentDatabase(), '^tvc_s[123]$') ORDER BY id;

CREATE TABLE tvc_n1 (id UInt8, x Tuple(a UInt16)) ENGINE = MergeTree ORDER BY id;
CREATE TABLE tvc_n2 (id UInt8, x Tuple(a UInt64)) ENGINE = MergeTree ORDER BY id;
CREATE TABLE tvc_n3 (id UInt8, x Tuple(a String)) ENGINE = MergeTree ORDER BY id;
INSERT INTO tvc_n1 VALUES (1, tuple(1));
INSERT INTO tvc_n2 VALUES (2, tuple(2));
INSERT INTO tvc_n3 VALUES (3, tuple('three'));
SELECT toTypeName(x) FROM merge(currentDatabase(), '^tvc_n[123]$') LIMIT 1;
SELECT id, x, variantType(x.a) FROM merge(currentDatabase(), '^tvc_n[123]$') ORDER BY id;

SELECT '-- named tuples by name';
SELECT toTypeName([CAST(tuple(1), 'Tuple(x UInt64)'), CAST((1, 'a'), 'Tuple(x UInt64, y String)')]),
    [CAST(tuple(1), 'Tuple(x UInt64)'), CAST((1, 'a'), 'Tuple(x UInt64, y String)')];
SELECT toTypeName([CAST(tuple(1), 'Tuple(x UInt64)'), CAST((1, 2), 'Tuple(x UInt64, y UInt64)')]),
    [CAST(tuple(1), 'Tuple(x UInt64)'), CAST((1, 2), 'Tuple(x UInt64, y UInt64)')];
SELECT toTypeName([CAST(tuple(map(1, 2)), 'Tuple(x Map(UInt64, UInt64))'), CAST((map(1, 2), map('a', 'b')), 'Tuple(x Map(UInt64, UInt64), y Map(String, String))')]),
    [CAST(tuple(map(1, 2)), 'Tuple(x Map(UInt64, UInt64))'), CAST((map(1, 2), map('a', 'b')), 'Tuple(x Map(UInt64, UInt64), y Map(String, String))')];
SELECT toTypeName([CAST((1, 'a'), 'Tuple(x UInt64, y String)'), CAST((2, 3, 4), 'Tuple(x UInt64, y UInt64, z UInt8)')]),
    [CAST((1, 'a'), 'Tuple(x UInt64, y String)'), CAST((2, 3, 4), 'Tuple(x UInt64, y UInt64, z UInt8)')];
SELECT toTypeName([CAST(tuple(1), 'Tuple(x UInt64)'), CAST((2, 3), 'Tuple(x UInt64, y Nullable(UInt64))')]),
    [CAST(tuple(1), 'Tuple(x UInt64)'), CAST((2, 3), 'Tuple(x UInt64, y Nullable(UInt64))')];
SELECT toTypeName([CAST((1, 'a'), 'Tuple(a UInt64, b String)'), CAST(('b', 2), 'Tuple(b String, a UInt64)')]),
    [CAST((1, 'a'), 'Tuple(a UInt64, b String)'), CAST(('b', 2), 'Tuple(b String, a UInt64)')];
SELECT toTypeName([CAST((1, 2), 'Tuple(a UInt64, b UInt64)'), CAST((3, 4), 'Tuple(b UInt64, a UInt64)')]),
    [CAST((1, 2), 'Tuple(a UInt64, b UInt64)'), CAST((3, 4), 'Tuple(b UInt64, a UInt64)')];

SELECT '-- tuples inside tuples';
SELECT toTypeName([CAST((1, tuple(1)), 'Tuple(a UInt64, b Tuple(x UInt64))'), CAST((2, (3, 4)), 'Tuple(a UInt64, b Tuple(x UInt64, y UInt64))')]),
    [CAST((1, tuple(1)), 'Tuple(a UInt64, b Tuple(x UInt64))'), CAST((2, (3, 4)), 'Tuple(a UInt64, b Tuple(x UInt64, y UInt64))')];
SELECT toTypeName([CAST(tuple((1, 'a')), 'Tuple(a Tuple(b UInt64, c String))'), CAST(tuple(tuple(2)), 'Tuple(a Tuple(c UInt64))')]),
    [CAST(tuple((1, 'a')), 'Tuple(a Tuple(b UInt64, c String))'), CAST(tuple(tuple(2)), 'Tuple(a Tuple(c UInt64))')];
SELECT toTypeName([CAST(tuple(tuple(tuple(1))), 'Tuple(a Tuple(b Tuple(x UInt64)))'), CAST(tuple(tuple((2, 'z'))), 'Tuple(a Tuple(b Tuple(x UInt64, y String)))')]),
    [CAST(tuple(tuple(tuple(1))), 'Tuple(a Tuple(b Tuple(x UInt64)))'), CAST(tuple(tuple((2, 'z'))), 'Tuple(a Tuple(b Tuple(x UInt64, y String)))')];
SELECT toTypeName([CAST(tuple((1, 2)), 'Tuple(a Tuple(UInt64, UInt64))'), CAST(((3, 'x'), 5), 'Tuple(a Tuple(UInt64, String), c UInt8)')]),
    [CAST(tuple((1, 2)), 'Tuple(a Tuple(UInt64, UInt64))'), CAST(((3, 'x'), 5), 'Tuple(a Tuple(UInt64, String), c UInt8)')];
SELECT toTypeName([(1, CAST(tuple(1), 'Tuple(x UInt64)')), (2, CAST((1, 2), 'Tuple(x UInt64, y UInt64)'))]),
    [(1, CAST(tuple(1), 'Tuple(x UInt64)')), (2, CAST((1, 2), 'Tuple(x UInt64, y UInt64)'))];
SELECT toTypeName([CAST(tuple([tuple(1)]), 'Tuple(a Array(Tuple(x UInt64)))'), CAST(tuple([(1, 2)]), 'Tuple(a Array(Tuple(x UInt64, y UInt64)))')]);
SELECT toTypeName([CAST(tuple(1), 'Nullable(Tuple(x UInt64))'), CAST((1, 2), 'Tuple(x UInt64, y UInt64)'), NULL]),
    [CAST(tuple(1), 'Nullable(Tuple(x UInt64))'), CAST((1, 2), 'Tuple(x UInt64, y UInt64)'), NULL];
SELECT toTypeName(if(number = 0, CAST((number, tuple(number)), 'Tuple(a UInt64, b Tuple(x UInt64))'), CAST((number, (number, number)), 'Tuple(a UInt64, b Tuple(x UInt64, y UInt64))'))),
    if(number = 0, CAST((number, tuple(number)), 'Tuple(a UInt64, b Tuple(x UInt64))'), CAST((number, (number, number)), 'Tuple(a UInt64, b Tuple(x UInt64, y UInt64))')) FROM numbers(2);
SELECT toTypeName(if(number = 0, (number, CAST(tuple(number), 'Tuple(x UInt64)')), (number, CAST((number, number), 'Tuple(x UInt64, y UInt64)')))),
    if(number = 0, (number, CAST(tuple(number), 'Tuple(x UInt64)')), (number, CAST((number, number), 'Tuple(x UInt64, y UInt64)'))) FROM numbers(2);

SELECT '-- unchanged shapes';
SELECT toTypeName([CAST(tuple(1), 'Tuple(x UInt64)'), (1, 'a')]);
SELECT toTypeName([tuple(), CAST(tuple(1), 'Tuple(x UInt64)')]);
SELECT toTypeName([CAST((1, 2), 'Tuple(a UInt64, b UInt64)'), (3, 'x')]);

SELECT '-- every caller';
SELECT toTypeName(if(number = 0, CAST((number, 'a'), 'Tuple(a UInt64, b String)'), CAST(('b', number), 'Tuple(b String, a UInt64)'))),
    if(number = 0, CAST((number, 'a'), 'Tuple(a UInt64, b String)'), CAST(('b', number), 'Tuple(b String, a UInt64)')) FROM numbers(2);
SELECT toTypeName(if(number = 0, CAST(('b', number), 'Tuple(b String, a UInt64)'), CAST((number, 'a'), 'Tuple(a UInt64, b String)'))),
    if(number = 0, CAST(('b', number), 'Tuple(b String, a UInt64)'), CAST((number, 'a'), 'Tuple(a UInt64, b String)')) FROM numbers(2);
SELECT toTypeName(if(number = 0, (number, CAST((number, 'a'), 'Tuple(a UInt64, b String)')), (number, CAST(('b', number), 'Tuple(b String, a UInt64)')))),
    if(number = 0, (number, CAST((number, 'a'), 'Tuple(a UInt64, b String)')), (number, CAST(('b', number), 'Tuple(b String, a UInt64)'))) FROM numbers(2);
SELECT toTypeName(if(number = 0, CAST(tuple(number), 'Tuple(x UInt64)'), CAST((number, number), 'Tuple(x UInt64, y UInt64)'))),
    if(number = 0, CAST(tuple(number), 'Tuple(x UInt64)'), CAST((number, number), 'Tuple(x UInt64, y UInt64)')) FROM numbers(2);
SELECT toTypeName(multiIf(number = 0, CAST(tuple(number), 'Tuple(x UInt64)'), number = 1, CAST((number, 'b'), 'Tuple(x UInt64, y String)'), CAST(('c', number), 'Tuple(y String, z UInt64)'))),
    multiIf(number = 0, CAST(tuple(number), 'Tuple(x UInt64)'), number = 1, CAST((number, 'b'), 'Tuple(x UInt64, y String)'), CAST(('c', number), 'Tuple(y String, z UInt64)')) FROM numbers(3);
SELECT toTypeName(CASE number WHEN 0 THEN CAST(tuple(number), 'Tuple(x UInt64)') WHEN 1 THEN CAST((number, 'b'), 'Tuple(x UInt64, y String)') ELSE CAST(('c', number), 'Tuple(y String, z UInt64)') END),
    CASE number WHEN 0 THEN CAST(tuple(number), 'Tuple(x UInt64)') WHEN 1 THEN CAST((number, 'b'), 'Tuple(x UInt64, y String)') ELSE CAST(('c', number), 'Tuple(y String, z UInt64)') END FROM numbers(3);
SELECT toTypeName(array(CAST(tuple(number), 'Tuple(x UInt64)'), CAST((number, 'b'), 'Tuple(x UInt64, y String)'))),
    array(CAST(tuple(number), 'Tuple(x UInt64)'), CAST((number, 'b'), 'Tuple(x UInt64, y String)')) FROM numbers(2);
SELECT toTypeName(map('a', CAST(tuple(number), 'Tuple(x UInt64)'), 'b', CAST((number, 'b'), 'Tuple(x UInt64, y String)'))),
    map('a', CAST(tuple(number), 'Tuple(x UInt64)'), 'b', CAST((number, 'b'), 'Tuple(x UInt64, y String)')) FROM numbers(2);
SELECT toTypeName(coalesce(if(number = 0, NULL, CAST(tuple(number), 'Tuple(x UInt64)')), CAST((number, 'b'), 'Tuple(x UInt64, y String)'))),
    coalesce(if(number = 0, NULL, CAST(tuple(number), 'Tuple(x UInt64)')), CAST((number, 'b'), 'Tuple(x UInt64, y String)')) FROM numbers(2);
SELECT toTypeName(ifNull(if(number = 0, NULL, CAST(tuple(number), 'Tuple(x UInt64)')), CAST((number, 'b'), 'Tuple(x UInt64, y String)'))),
    ifNull(if(number = 0, NULL, CAST(tuple(number), 'Tuple(x UInt64)')), CAST((number, 'b'), 'Tuple(x UInt64, y String)')) FROM numbers(2);
SELECT toTypeName(t), t FROM (SELECT CAST(tuple(1), 'Tuple(x UInt64)') AS t UNION ALL SELECT CAST((2, 'b'), 'Tuple(x UInt64, y String)')) ORDER BY t.x;
SELECT toTypeName(t), t FROM (SELECT CAST(tuple(toDate('1970-01-02')), 'Tuple(a Date)') AS t UNION ALL SELECT CAST(tuple(toUInt64(1)), 'Tuple(b UInt64)') AS t) ORDER BY t.b;
SELECT t, t.a, t.b FROM (SELECT CAST((toDate('1970-01-06'), toUInt16(1)), 'Tuple(a Date, b UInt16)') AS t UNION ALL SELECT CAST((toUInt16(5), toDate('1970-01-02')), 'Tuple(b UInt16, a Date)') AS t) ORDER BY t.b;
SELECT toTypeName(t), t FROM (SELECT CAST(tuple(toDate('1970-01-01')), 'Tuple(a Date)') AS t UNION ALL SELECT CAST(tuple(toUInt64(0)), 'Tuple(b UInt64)') AS t);
SELECT toTypeName(t), variantType(tupleElement(t, 1)), t FROM (SELECT tuple(toDate('1970-01-01')) AS t UNION ALL SELECT tuple(toUInt64(0)) AS t) ORDER BY 2;
SELECT toTypeName(t), variantType(t), t FROM (SELECT toDate('1970-01-01') AS t UNION ALL SELECT toUInt64(0) AS t) ORDER BY 2;
SELECT variantType(t), t FROM (SELECT CAST(toDate('1970-01-01'), 'Variant(Date, UInt64)') AS t UNION ALL SELECT CAST(toUInt64(0), 'Variant(Date, UInt64)') AS t) ORDER BY 1;
SELECT toTypeName(t), variantType(t), t FROM (SELECT toUInt64(0) AS t UNION ALL SELECT CAST(toUInt64(0), 'Variant(Date, UInt64)') AS t);

SELECT '-- named tuples by name: Merge';
DROP TABLE IF EXISTS tvc_bmerge;
DROP TABLE IF EXISTS tvc_b1;
DROP TABLE IF EXISTS tvc_b2;
DROP TABLE IF EXISTS tvc_c1;
DROP TABLE IF EXISTS tvc_c2;
CREATE TABLE tvc_b1 (id UInt8, t Tuple(x UInt64)) ENGINE = MergeTree ORDER BY id;
CREATE TABLE tvc_b2 (id UInt8, t Tuple(x UInt64, y UInt64)) ENGINE = MergeTree ORDER BY id;
INSERT INTO tvc_b1 VALUES (1, tuple(10));
INSERT INTO tvc_b2 VALUES (2, (20, 21));
SELECT toTypeName(t) FROM merge(currentDatabase(), '^tvc_b[12]$') LIMIT 1;
SELECT id, t, t.x, t.y FROM merge(currentDatabase(), '^tvc_b[12]$') ORDER BY id;
CREATE TABLE tvc_bmerge ENGINE = Merge(currentDatabase(), '^tvc_b[12]$');
SELECT toTypeName(t) FROM tvc_bmerge LIMIT 1;
SELECT id, t, t.x, t.y FROM tvc_bmerge ORDER BY id;
CREATE TABLE tvc_c1 (id UInt8, t Tuple(a Tuple(x UInt64))) ENGINE = MergeTree ORDER BY id;
CREATE TABLE tvc_c2 (id UInt8, t Tuple(a Tuple(x UInt64, y String))) ENGINE = MergeTree ORDER BY id;
INSERT INTO tvc_c1 VALUES (1, tuple(tuple(10)));
INSERT INTO tvc_c2 VALUES (2, tuple((20, 'twenty')));
SELECT toTypeName(t) FROM merge(currentDatabase(), '^tvc_c[12]$') LIMIT 1;
SELECT id, t, t.a.x, t.a.y FROM merge(currentDatabase(), '^tvc_c[12]$') ORDER BY id;

SELECT '-- inside Array and Map';
SELECT toTypeName([CAST(tuple([(1, 2)]), 'Tuple(joins Array(Tuple(build_rows UInt64, probe_rows UInt64)))'), CAST(tuple([(1, 2, 3)]), 'Tuple(joins Array(Tuple(build_rows UInt64, probe_rows UInt64, output_cardinality UInt64)))')]),
    [CAST(tuple([(1, 2)]), 'Tuple(joins Array(Tuple(build_rows UInt64, probe_rows UInt64)))'), CAST(tuple([(1, 2, 3)]), 'Tuple(joins Array(Tuple(build_rows UInt64, probe_rows UInt64, output_cardinality UInt64)))')];
SELECT toTypeName(if(number = 0, CAST(tuple([(number, 2)]), 'Tuple(joins Array(Tuple(build_rows UInt64, probe_rows UInt64)))'), CAST(tuple([(number, 2, 3), (4, 5, 6)]), 'Tuple(joins Array(Tuple(build_rows UInt64, probe_rows UInt64, output_cardinality UInt64)))'))),
    if(number = 0, CAST(tuple([(number, 2)]), 'Tuple(joins Array(Tuple(build_rows UInt64, probe_rows UInt64)))'), CAST(tuple([(number, 2, 3), (4, 5, 6)]), 'Tuple(joins Array(Tuple(build_rows UInt64, probe_rows UInt64, output_cardinality UInt64)))')) FROM numbers(2);
SELECT toTypeName(t), t FROM (SELECT CAST(tuple([(number + 1, 2)]), 'Tuple(joins Array(Tuple(build_rows UInt64, probe_rows UInt64)))') AS t FROM numbers(1) UNION ALL SELECT CAST(tuple([(number + 4, 5, 6)]), 'Tuple(joins Array(Tuple(build_rows UInt64, probe_rows UInt64, output_cardinality UInt64)))') AS t FROM numbers(1)) ORDER BY t.joins.build_rows;
SELECT toTypeName([CAST(tuple(map(1, 2)), 'Tuple(x Map(UInt64, UInt64))'), CAST((map(1, 'a'), map(2, 'b')), 'Tuple(x Map(UInt64, String), y Map(UInt64, String))')]),
    [CAST(tuple(map(1, 2)), 'Tuple(x Map(UInt64, UInt64))'), CAST((map(1, 'a'), map(2, 'b')), 'Tuple(x Map(UInt64, String), y Map(UInt64, String))')];
SELECT toTypeName([[1], ['a']]), array([1], ['a']);
SELECT toTypeName([[1], ['a'], []]), array([1], ['a'], []);
SELECT toTypeName([[[1]], [['a']], []]), array([[1]], [['a']], []);
SELECT toTypeName([[], [1]]), array([], [1]);
SELECT toTypeName([[toNullable(1), NULL], ['a']]), array([toNullable(1), NULL], ['a']);
SELECT toTypeName([NULL, [1], ['a']]), array(NULL, [1], ['a']);
SELECT toTypeName([[1], [[1]]]), array([1], [[1]]);
SELECT toTypeName([[[1]], [1]]), array([[1]], [1]);
SELECT toTypeName(array([[]], [[[1]]], [[['a']]])), array([[]], [[[1]]], [[['a']]]);
SELECT toTypeName(array(materialize(CAST(([[]], 1), 'Tuple(x Array(Array(Nothing)), y UInt8)')), materialize(CAST(([[[1]]], 'a'), 'Tuple(x Array(Array(Array(UInt8))), y String)')))),
    array(materialize(CAST(([[]], 1), 'Tuple(x Array(Array(Nothing)), y UInt8)')), materialize(CAST(([[[1]]], 'a'), 'Tuple(x Array(Array(Array(UInt8))), y String)')));
SELECT toTypeName([CAST(([[]], 'x'), 'Tuple(a Array(Array(Nothing)), b String)'), CAST(([[1]], 1), 'Tuple(a Array(Array(UInt8)), b UInt8)')]),
    [CAST(([[]], 'x'), 'Tuple(a Array(Array(Nothing)), b String)'), CAST(([[1]], 1), 'Tuple(a Array(Array(UInt8)), b UInt8)')];
SELECT toTypeName(array(CAST(([[]], 1), 'Tuple(Array(Array(Nothing)), UInt8)'), CAST((1::Dynamic, 'a'), 'Tuple(Dynamic, String)'))),
    array(CAST(([[]], 1), 'Tuple(Array(Array(Nothing)), UInt8)'), CAST((1::Dynamic, 'a'), 'Tuple(Dynamic, String)'));
SELECT toTypeName([[[]], [[1]], [['a']]]), array([[]], [[1]], [['a']]);
SELECT toTypeName([[map('k', 1)], [1]]), array([map('k', 1)], [1]);
SELECT toTypeName([map('k', 1), map('k', 'a')]), array(map('k', 1), map('k', 'a'));
SELECT toTypeName([map(toUInt8(1), 1), map(toUInt16(2), 'a')]), array(map(toUInt8(1), 1), map(toUInt16(2), 'a'));
SELECT toTypeName([map(1, 1), map('a', 1)]), array(map(1, 1), map('a', 1));
SELECT toTypeName(if(number = 0, [number], [toString(number)])), if(number = 0, [number], [toString(number)]) FROM numbers(2);
SELECT toTypeName(if(number = 0, [toUInt64(number)], [1.5])), if(number = 0, [toUInt64(number)], [1.5]) FROM numbers(2);
SELECT toTypeName(if(number = 0, map('k', number), map('k', toString(number)))), if(number = 0, map('k', number), map('k', toString(number))) FROM numbers(2);
-- `if` casts the values of Maps as arrays, which CAST cannot convert between depths: the Variant of the whole Maps.
SELECT toTypeName(if(number = 0, map('k', 1), map('k', [2]))), if(number = 0, map('k', 1), map('k', [2])) FROM numbers(2);
SELECT toTypeName(if(number = 0, map('k', [1]), map('k', [[2]]))), if(number = 0, map('k', [1]), map('k', [[2]])) FROM numbers(2);
SELECT toTypeName(if(number = 0, tuple(map('k', 1)), tuple(map('k', [2])))), if(number = 0, tuple(map('k', 1)), tuple(map('k', [2]))) FROM numbers(2);
SELECT toTypeName(multiIf(number = 0, map('k', 1), map('k', [2]))), multiIf(number = 0, map('k', 1), map('k', [2])) FROM numbers(2);
SELECT toTypeName(CASE WHEN number = 0 THEN map('k', 1) ELSE map('k', [2]) END), CASE WHEN number = 0 THEN map('k', 1) ELSE map('k', [2]) END FROM numbers(2);
-- The same for keys: an empty array key and a deeper array key.
SELECT toTypeName(if(number = 0, map([], 1), map([[1]], 'a'))), if(number = 0, map([], 1), map([[1]], 'a')) FROM numbers(2);
SELECT toTypeName(multiIf(number = 0, map([], 1), map([[1]], 'a'))), multiIf(number = 0, map([], 1), map([[1]], 'a')) FROM numbers(2);
SELECT toTypeName(if(number = 0, tuple(map([], 1)), tuple(map([[1]], 'a')))), if(number = 0, tuple(map([], 1)), tuple(map([[1]], 'a'))) FROM numbers(2);
SELECT toTypeName(ifNull(if(number = 0, NULL, tuple(map([], 1))), tuple(map([[1]], 'a')))), ifNull(if(number = 0, NULL, tuple(map([], 1))), tuple(map([[1]], 'a'))) FROM numbers(2);
SELECT toTypeName(if(number = 0, map([], 1), map([1], 'a'))), if(number = 0, map([], 1), map([1], 'a')) FROM numbers(2);
SELECT toTypeName(multiIf(number = 0, [number], number = 1, ['a'], [toDate('2020-01-01')])), multiIf(number = 0, [number], number = 1, ['a'], [toDate('2020-01-01')]) FROM numbers(3);
SELECT toTypeName(CASE number WHEN 0 THEN [1] ELSE ['a'] END), CASE number WHEN 0 THEN [1] ELSE ['a'] END FROM numbers(2);
SELECT toTypeName(array([number], [toString(number)])), array([number], [toString(number)]) FROM numbers(2);
SELECT toTypeName(map('a', [number], 'b', [toString(number)])), map('a', [number], 'b', [toString(number)]) FROM numbers(2);
SELECT toTypeName(if(number = 0, [CAST('a', 'Enum8(\'a\' = 1)')], [CAST('b', 'Enum8(\'b\' = 2)')])), if(number = 0, [CAST('a', 'Enum8(\'a\' = 1)')], [CAST('b', 'Enum8(\'b\' = 2)')]) FROM numbers(2);
SELECT toTypeName(a), variantType(a[1]), a FROM (SELECT [toDate('1970-01-01')] AS a UNION ALL SELECT [toUInt64(0)] AS a) ORDER BY 2;
SELECT toTypeName(m), variantType(m['k']), m FROM (SELECT map('k', toDate('1970-01-01')) AS m UNION ALL SELECT map('k', toUInt64(0)) AS m) ORDER BY 2;

SELECT '-- inside Array and Map: Merge';
DROP TABLE IF EXISTS tvc_jmerge;
DROP TABLE IF EXISTS tvc_j1;
DROP TABLE IF EXISTS tvc_j2;
DROP TABLE IF EXISTS tvc_p1;
DROP TABLE IF EXISTS tvc_p2;
DROP TABLE IF EXISTS tvc_l1;
DROP TABLE IF EXISTS tvc_l2;
DROP TABLE IF EXISTS tvc_d1;
DROP TABLE IF EXISTS tvc_d2;
CREATE TABLE tvc_j1 (id UInt8, t Tuple(joins Array(Tuple(build_rows UInt64, probe_rows UInt64)))) ENGINE = MergeTree ORDER BY id;
CREATE TABLE tvc_j2 (id UInt8, t Tuple(joins Array(Tuple(build_rows UInt64, probe_rows UInt64, output_cardinality UInt64)))) ENGINE = MergeTree ORDER BY id;
INSERT INTO tvc_j1 VALUES (1, tuple([])), (2, tuple([(10, 11), (12, 13)]));
INSERT INTO tvc_j2 VALUES (3, tuple([(20, 21, 22)])), (4, tuple([(30, 31, 32), (33, 34, 35)]));
SELECT toTypeName(t) FROM merge(currentDatabase(), '^tvc_j[12]$') LIMIT 1;
SELECT id, t, t.joins.build_rows, t.joins.output_cardinality FROM merge(currentDatabase(), '^tvc_j[12]$') ORDER BY id;
CREATE TABLE tvc_jmerge ENGINE = Merge(currentDatabase(), '^tvc_j[12]$');
SELECT toTypeName(t) FROM tvc_jmerge LIMIT 1;
SELECT id, t, t.joins.build_rows, t.joins.output_cardinality FROM tvc_jmerge ORDER BY id;
CREATE TABLE tvc_p1 (id UInt8, m Map(String, UInt64)) ENGINE = MergeTree ORDER BY id;
CREATE TABLE tvc_p2 (id UInt8, m Map(String, String)) ENGINE = MergeTree ORDER BY id;
INSERT INTO tvc_p1 VALUES (1, {'k': 1});
INSERT INTO tvc_p2 VALUES (2, {'k': 'v'});
SELECT toTypeName(m) FROM merge(currentDatabase(), '^tvc_p[12]$') LIMIT 1;
SELECT id, m, m['k'] FROM merge(currentDatabase(), '^tvc_p[12]$') ORDER BY id;
CREATE TABLE tvc_l1 (id UInt8, a Array(LowCardinality(String))) ENGINE = MergeTree ORDER BY id;
CREATE TABLE tvc_l2 (id UInt8, a Array(UInt64)) ENGINE = MergeTree ORDER BY id;
INSERT INTO tvc_l1 VALUES (1, ['x', 'y']);
INSERT INTO tvc_l2 VALUES (2, [5]);
SELECT toTypeName(a) FROM merge(currentDatabase(), '^tvc_l[12]$') LIMIT 1;
SELECT id, a FROM merge(currentDatabase(), '^tvc_l[12]$') ORDER BY id;
CREATE TABLE tvc_d1 (id UInt8, a Array(UInt64)) ENGINE = MergeTree ORDER BY id;
CREATE TABLE tvc_d2 (id UInt8, a Array(Array(UInt64))) ENGINE = MergeTree ORDER BY id;
INSERT INTO tvc_d1 VALUES (1, [1, 2]);
INSERT INTO tvc_d2 VALUES (2, [[3], [4, 5]]);
SELECT toTypeName(a) FROM merge(currentDatabase(), '^tvc_d[12]$') LIMIT 1;
SELECT id, a FROM merge(currentDatabase(), '^tvc_d[12]$') ORDER BY id;

SELECT '-- use_variant_as_common_type_for_tuple_elements = 0';
SELECT toTypeName([(1, 2), (3, '4')]) SETTINGS use_variant_as_common_type_for_tuple_elements = 0;
SELECT toTypeName(if(number = 0, (1, 2), (3, toString(number)))) FROM numbers(1) SETTINGS use_variant_as_common_type_for_tuple_elements = 0;
SELECT toTypeName([((1, 2), 'a'), ((3, '4'), 'b')]) SETTINGS use_variant_as_common_type_for_tuple_elements = 0;
SELECT toTypeName(CASE number WHEN 0 THEN (1, 2) ELSE (3, '4') END) FROM numbers(1) SETTINGS use_variant_as_common_type_for_tuple_elements = 0;
SELECT toTypeName(array((1, 2), (3, toString(number)))) FROM numbers(1) SETTINGS use_variant_as_common_type_for_tuple_elements = 0;
SELECT toTypeName(multiIf(number = 0, (1, 2), number = 1, ('a', 3), (toDate('2020-01-01'), 4))) FROM numbers(1) SETTINGS use_variant_as_common_type_for_tuple_elements = 0;
SELECT toTypeName(map('a', (1, 2), 'b', (3, '4'))) SETTINGS use_variant_as_common_type_for_tuple_elements = 0;
SELECT toTypeName(coalesce(if(number = 0, NULL, (1, 2)), (3, '4'))) FROM numbers(1) SETTINGS use_variant_as_common_type_for_tuple_elements = 0;
SELECT toTypeName(ifNull(if(number = 0, NULL, (1, 2)), (3, '4'))) FROM numbers(1) SETTINGS use_variant_as_common_type_for_tuple_elements = 0;
SELECT toTypeName(x) FROM (SELECT (1, 2) AS x UNION ALL SELECT (3, 'x')) LIMIT 1 SETTINGS use_variant_as_common_type_for_tuple_elements = 0;
SELECT toTypeName(t) FROM (SELECT CAST(tuple(toDate('1970-01-02')), 'Tuple(a Date)') AS t UNION ALL SELECT CAST(tuple(toUInt64(1)), 'Tuple(b UInt64)') AS t) LIMIT 1 SETTINGS use_variant_as_common_type_for_tuple_elements = 0;
SELECT toTypeName(x) FROM merge(currentDatabase(), '^tvc_m[12]$') LIMIT 1 SETTINGS use_variant_as_common_type_for_tuple_elements = 0;
SELECT toTypeName([(1, 2), (3, '4')]) SETTINGS compatibility = '26.12';
SELECT toTypeName([CAST(tuple(1), 'Tuple(x UInt64)'), CAST((1, 'a'), 'Tuple(x UInt64, y String)')]) SETTINGS use_variant_as_common_type_for_tuple_elements = 0;
SELECT toTypeName([CAST(tuple(map(1, 2)), 'Tuple(x Map(UInt64, UInt64))'), CAST((map(1, 2), map('a', 'b')), 'Tuple(x Map(UInt64, UInt64), y Map(String, String))')]) SETTINGS use_variant_as_common_type_for_tuple_elements = 0;
SELECT toTypeName(t) FROM merge(currentDatabase(), '^tvc_b[12]$') LIMIT 1 SETTINGS use_variant_as_common_type_for_tuple_elements = 0;
SELECT toTypeName([CAST(tuple(1), 'Tuple(x UInt64)'), CAST((1, 'a'), 'Tuple(x UInt64, y String)')]) SETTINGS compatibility = '26.12';
SELECT toTypeName([CAST(tuple(map(1, 2)), 'Tuple(x Map(UInt64, UInt64))'), CAST((map(1, 2), map('a', 'b')), 'Tuple(x Map(UInt64, UInt64), y Map(String, String))')]) SETTINGS compatibility = '26.12';
SELECT toTypeName(t) FROM merge(currentDatabase(), '^tvc_b[12]$') LIMIT 1 SETTINGS compatibility = '26.12';
SELECT toTypeName([CAST(tuple([(1, 2)]), 'Tuple(joins Array(Tuple(build_rows UInt64, probe_rows UInt64)))'), CAST(tuple([(1, 2, 3)]), 'Tuple(joins Array(Tuple(build_rows UInt64, probe_rows UInt64, output_cardinality UInt64)))')]) SETTINGS use_variant_as_common_type_for_tuple_elements = 0;
SELECT toTypeName([[1], ['a']]) SETTINGS use_variant_as_common_type_for_tuple_elements = 0;
SELECT toTypeName([map('k', 1), map('k', 'a')]) SETTINGS use_variant_as_common_type_for_tuple_elements = 0;
SELECT toTypeName(t) FROM merge(currentDatabase(), '^tvc_j[12]$') LIMIT 1 SETTINGS use_variant_as_common_type_for_tuple_elements = 0;
SELECT toTypeName([CAST(tuple([(1, 2)]), 'Tuple(joins Array(Tuple(build_rows UInt64, probe_rows UInt64)))'), CAST(tuple([(1, 2, 3)]), 'Tuple(joins Array(Tuple(build_rows UInt64, probe_rows UInt64, output_cardinality UInt64)))')]) SETTINGS compatibility = '26.12';
SELECT toTypeName([[1], ['a']]) SETTINGS compatibility = '26.12';
SELECT toTypeName([map('k', 1), map('k', 'a')]) SETTINGS compatibility = '26.12';
SELECT toTypeName(t) FROM merge(currentDatabase(), '^tvc_j[12]$') LIMIT 1 SETTINGS compatibility = '26.12';

SELECT '-- use_variant_as_common_type = 0';
SELECT [(1, 2), (3, '4')] SETTINGS use_variant_as_common_type = 0; -- { serverError NO_COMMON_TYPE }
SELECT [CAST(tuple(1), 'Tuple(x UInt64)'), CAST((1, 'a'), 'Tuple(x UInt64, y String)')] SETTINGS use_variant_as_common_type = 0; -- { serverError NO_COMMON_TYPE }
SELECT [[1], ['a']] SETTINGS use_variant_as_common_type = 0; -- { serverError NO_COMMON_TYPE }
SELECT toTypeName(t) FROM merge(currentDatabase(), '^tvc_b[12]$') LIMIT 1 SETTINGS use_variant_as_common_type = 0;

DROP TABLE tvc_merge;
DROP TABLE tvc_m1;
DROP TABLE tvc_m2;
DROP TABLE tvc_s1;
DROP TABLE tvc_s2;
DROP TABLE tvc_s3;
DROP TABLE tvc_n1;
DROP TABLE tvc_n2;
DROP TABLE tvc_n3;
DROP TABLE tvc_bmerge;
DROP TABLE tvc_b1;
DROP TABLE tvc_b2;
DROP TABLE tvc_c1;
DROP TABLE tvc_c2;
DROP TABLE tvc_jmerge;
DROP TABLE tvc_j1;
DROP TABLE tvc_j2;
DROP TABLE tvc_p1;
DROP TABLE tvc_p2;
DROP TABLE tvc_l1;
DROP TABLE tvc_l2;
DROP TABLE tvc_d1;
DROP TABLE tvc_d2;
