-- The JIT must give the results of RE2 on invalid UTF-8, where `.`, `[^a]`, `\D`, `\W` and `\S` match code points.
-- `match` of a constant haystack does not use the JIT, so the haystacks are materialized.

SET compile_regular_expressions = 1;
SET min_count_to_compile_regular_expression = 0;

SELECT '-- a run stops before a byte that starts no sequence';
SELECT match(materialize(concat('x', unhex('80'))), '^[^a]+$');
SELECT match(materialize(concat('x', unhex('BF'), 'y')), '^\\D+$');
SELECT match(materialize(concat('x', unhex('C3'))), '^.*$');
SELECT match(materialize(concat('-', unhex('C3'), 'y')), '^\\W*y');
SELECT match(materialize(concat('x', unhex('E282'))), '^\\S+$');
SELECT match(materialize(concat('x', unhex('C0AF'))), '^[^a]+$');
SELECT match(materialize(concat('x', unhex('F5808080'))), '^[^a]+$');
SELECT match(materialize(concat('x', unhex('FF'))), '^[^a]+$');

SELECT '-- RE2 accepts overlong E0, surrogates and F4 above U+10FFFF';
SELECT match(materialize(unhex('E08080')), '^[^a]+$');
SELECT match(materialize(unhex('EDA080')), '^[^a]+$');
SELECT match(materialize(unhex('F4908080')), '^[^a]+$');

SELECT '-- valid UTF-8';
SELECT match(materialize('xéж😀'), '^[^a]+$'), match(materialize('xéж😀a'), '^[^a]+$');

SELECT '-- the start of a match';
SELECT match(materialize(concat(unhex('A9'), '/')), '[^/]+/'), match(materialize(concat(unhex('C3A9'), '/')), '[^/]+/');
SELECT match(materialize(concat('1', unhex('80'), 'x')), '1[^x]*x'), match(materialize(concat('1', unhex('C280'), 'x')), '1[^x]*x');

SELECT '-- extract, extractAll, replaceRegexpOne, replaceRegexpAll';
SELECT hex(extract(materialize(concat('ab', unhex('FF'), 'cd')), '^(.*)'));
SELECT hex(extract(materialize(concat('xé', unhex('C3'), 'y/')), '^([^/]+)'));
SELECT arrayMap(x -> hex(x), extractAll(materialize(concat('a', unhex('80'), 'é/c', unhex('E080'))), '[^/]+'));
SELECT hex(replaceRegexpOne(materialize(concat('ab', unhex('FF'), 'c')), '.+', '<\\0>'));
SELECT hex(replaceRegexpAll(materialize(concat('ab', unhex('FF'), 'c', unhex('C3'), 'd')), '[^/]+', '<\\0>'));

SELECT '-- a pattern that is not UTF-8: RE2 runs in Latin-1';
SELECT match(materialize(unhex('FF8081')), '^\xFF[^x]+$'), match(materialize(unhex('FF8081')), '^\xFF.*$');

SELECT '-- the same results as RE2 on random rows';
DROP TABLE IF EXISTS t_jit_regexp_invalid_utf8;
CREATE TABLE t_jit_regexp_invalid_utf8 (s String) ENGINE = Memory;
INSERT INTO t_jit_regexp_invalid_utf8
    WITH [unhex('80'), unhex('BF'), unhex('C3'), unhex('E080'), unhex('E08080'), unhex('C0AF'), unhex('EDA080'), unhex('F4908080'),
        unhex('F09F98'), unhex('FF'), 'é', 'ж', '😀', 'a', 'b', 'x', '/', '1'] AS alphabet
    SELECT arrayStringConcat(arrayMap(i -> alphabet[1 + cityHash64(number, i) % length(alphabet)], range(number % 9)))
    FROM numbers(3000);
SELECT countIf(NOT isValidUTF8(s)) > 1000 FROM t_jit_regexp_invalid_utf8;
SELECT '^[^a]+$', (SELECT sum(cityHash64(s, match(s, '^[^a]+$'), extract(s, '^[^a]+$'), extractAll(s, '^[^a]+$'), replaceRegexpOne(s, '^[^a]+$', '<\\0>'), replaceRegexpAll(s, '^[^a]+$', '<\\0>'))) FROM t_jit_regexp_invalid_utf8)
    = (SELECT sum(cityHash64(s, match(s, '^[^a]+$'), extract(s, '^[^a]+$'), extractAll(s, '^[^a]+$'), replaceRegexpOne(s, '^[^a]+$', '<\\0>'), replaceRegexpAll(s, '^[^a]+$', '<\\0>'))) FROM t_jit_regexp_invalid_utf8 SETTINGS compile_regular_expressions = 0);
SELECT '^.*$', (SELECT sum(cityHash64(s, match(s, '^.*$'), extract(s, '^.*$'), extractAll(s, '^.*$'), replaceRegexpOne(s, '^.*$', '<\\0>'), replaceRegexpAll(s, '^.*$', '<\\0>'))) FROM t_jit_regexp_invalid_utf8)
    = (SELECT sum(cityHash64(s, match(s, '^.*$'), extract(s, '^.*$'), extractAll(s, '^.*$'), replaceRegexpOne(s, '^.*$', '<\\0>'), replaceRegexpAll(s, '^.*$', '<\\0>'))) FROM t_jit_regexp_invalid_utf8 SETTINGS compile_regular_expressions = 0);
SELECT '^\\D+$', (SELECT sum(cityHash64(s, match(s, '^\\D+$'), extract(s, '^\\D+$'), extractAll(s, '^\\D+$'), replaceRegexpOne(s, '^\\D+$', '<\\0>'), replaceRegexpAll(s, '^\\D+$', '<\\0>'))) FROM t_jit_regexp_invalid_utf8)
    = (SELECT sum(cityHash64(s, match(s, '^\\D+$'), extract(s, '^\\D+$'), extractAll(s, '^\\D+$'), replaceRegexpOne(s, '^\\D+$', '<\\0>'), replaceRegexpAll(s, '^\\D+$', '<\\0>'))) FROM t_jit_regexp_invalid_utf8 SETTINGS compile_regular_expressions = 0);
SELECT '^(?:x)?[^/]+/', (SELECT sum(cityHash64(s, match(s, '^(?:x)?[^/]+/'), extract(s, '^(?:x)?[^/]+/'), extractAll(s, '^(?:x)?[^/]+/'), replaceRegexpOne(s, '^(?:x)?[^/]+/', '<\\0>'), replaceRegexpAll(s, '^(?:x)?[^/]+/', '<\\0>'))) FROM t_jit_regexp_invalid_utf8)
    = (SELECT sum(cityHash64(s, match(s, '^(?:x)?[^/]+/'), extract(s, '^(?:x)?[^/]+/'), extractAll(s, '^(?:x)?[^/]+/'), replaceRegexpOne(s, '^(?:x)?[^/]+/', '<\\0>'), replaceRegexpAll(s, '^(?:x)?[^/]+/', '<\\0>'))) FROM t_jit_regexp_invalid_utf8 SETTINGS compile_regular_expressions = 0);
SELECT '[^/]+/', (SELECT sum(cityHash64(s, match(s, '[^/]+/'), extract(s, '[^/]+/'), extractAll(s, '[^/]+/'), replaceRegexpOne(s, '[^/]+/', '<\\0>'), replaceRegexpAll(s, '[^/]+/', '<\\0>'))) FROM t_jit_regexp_invalid_utf8)
    = (SELECT sum(cityHash64(s, match(s, '[^/]+/'), extract(s, '[^/]+/'), extractAll(s, '[^/]+/'), replaceRegexpOne(s, '[^/]+/', '<\\0>'), replaceRegexpAll(s, '[^/]+/', '<\\0>'))) FROM t_jit_regexp_invalid_utf8 SETTINGS compile_regular_expressions = 0);
SELECT 'x[^a]+$', (SELECT sum(cityHash64(s, match(s, 'x[^a]+$'), extract(s, 'x[^a]+$'), extractAll(s, 'x[^a]+$'), replaceRegexpOne(s, 'x[^a]+$', '<\\0>'), replaceRegexpAll(s, 'x[^a]+$', '<\\0>'))) FROM t_jit_regexp_invalid_utf8)
    = (SELECT sum(cityHash64(s, match(s, 'x[^a]+$'), extract(s, 'x[^a]+$'), extractAll(s, 'x[^a]+$'), replaceRegexpOne(s, 'x[^a]+$', '<\\0>'), replaceRegexpAll(s, 'x[^a]+$', '<\\0>'))) FROM t_jit_regexp_invalid_utf8 SETTINGS compile_regular_expressions = 0);
SELECT 'a[^b]+b', (SELECT sum(cityHash64(s, match(s, 'a[^b]+b'), extract(s, 'a[^b]+b'), extractAll(s, 'a[^b]+b'), replaceRegexpOne(s, 'a[^b]+b', '<\\0>'), replaceRegexpAll(s, 'a[^b]+b', '<\\0>'))) FROM t_jit_regexp_invalid_utf8)
    = (SELECT sum(cityHash64(s, match(s, 'a[^b]+b'), extract(s, 'a[^b]+b'), extractAll(s, 'a[^b]+b'), replaceRegexpOne(s, 'a[^b]+b', '<\\0>'), replaceRegexpAll(s, 'a[^b]+b', '<\\0>'))) FROM t_jit_regexp_invalid_utf8 SETTINGS compile_regular_expressions = 0);
SELECT '/[^/]*$', (SELECT sum(cityHash64(s, match(s, '/[^/]*$'), extract(s, '/[^/]*$'), extractAll(s, '/[^/]*$'), replaceRegexpOne(s, '/[^/]*$', '<\\0>'), replaceRegexpAll(s, '/[^/]*$', '<\\0>'))) FROM t_jit_regexp_invalid_utf8)
    = (SELECT sum(cityHash64(s, match(s, '/[^/]*$'), extract(s, '/[^/]*$'), extractAll(s, '/[^/]*$'), replaceRegexpOne(s, '/[^/]*$', '<\\0>'), replaceRegexpAll(s, '/[^/]*$', '<\\0>'))) FROM t_jit_regexp_invalid_utf8 SETTINGS compile_regular_expressions = 0);
SELECT '1\\D*$', (SELECT sum(cityHash64(s, match(s, '1\\D*$'), extract(s, '1\\D*$'), extractAll(s, '1\\D*$'), replaceRegexpOne(s, '1\\D*$', '<\\0>'), replaceRegexpAll(s, '1\\D*$', '<\\0>'))) FROM t_jit_regexp_invalid_utf8)
    = (SELECT sum(cityHash64(s, match(s, '1\\D*$'), extract(s, '1\\D*$'), extractAll(s, '1\\D*$'), replaceRegexpOne(s, '1\\D*$', '<\\0>'), replaceRegexpAll(s, '1\\D*$', '<\\0>'))) FROM t_jit_regexp_invalid_utf8 SETTINGS compile_regular_expressions = 0);
DROP TABLE t_jit_regexp_invalid_utf8;

SELECT '-- rows that are valid UTF-8 only together';
SELECT hex(s), match(s, '^[^a]+$'), match(s, '^.*$') FROM (SELECT arrayJoin([concat('x', unhex('C3')), concat(unhex('A9'), 'y'), 'é', concat('ж', unhex('E2')), '', unhex('82AC')]) AS s);
SELECT arrayMap(x -> hex(x), extractAll(concat('é', unhex('C3'), '/x'), '[^/]+'));

SELECT '-- many chunks, some invalid rows, rows longer than a chunk';
DROP TABLE IF EXISTS t_jit_regexp_chunks;
CREATE TABLE t_jit_regexp_chunks (s String) ENGINE = Memory;
INSERT INTO t_jit_regexp_chunks
    SELECT multiIf(
        number % 5000 = 1234, concat('xж', unhex('80'), 'é'),
        number % 7919 = 7000, concat('xé', unhex('E282')),
        number % 30000 = 17, repeat('xж', 40000),
        repeat(['жé😀/', 'x日', 'é', 'xa/ж'][1 + number % 4], number % 9))
    FROM numbers(100000);
SELECT '^[^a]+$', (SELECT sum(cityHash64(s, match(s, '^[^a]+$'), extract(s, '^[^a]+$'), extractAll(s, '^[^a]+$'), replaceRegexpOne(s, '^[^a]+$', '<\\0>'), replaceRegexpAll(s, '^[^a]+$', '<\\0>'))) FROM t_jit_regexp_chunks)
    = (SELECT sum(cityHash64(s, match(s, '^[^a]+$'), extract(s, '^[^a]+$'), extractAll(s, '^[^a]+$'), replaceRegexpOne(s, '^[^a]+$', '<\\0>'), replaceRegexpAll(s, '^[^a]+$', '<\\0>'))) FROM t_jit_regexp_chunks SETTINGS compile_regular_expressions = 0);
SELECT '^.*$', (SELECT sum(cityHash64(s, match(s, '^.*$'), extract(s, '^.*$'), extractAll(s, '^.*$'), replaceRegexpOne(s, '^.*$', '<\\0>'), replaceRegexpAll(s, '^.*$', '<\\0>'))) FROM t_jit_regexp_chunks)
    = (SELECT sum(cityHash64(s, match(s, '^.*$'), extract(s, '^.*$'), extractAll(s, '^.*$'), replaceRegexpOne(s, '^.*$', '<\\0>'), replaceRegexpAll(s, '^.*$', '<\\0>'))) FROM t_jit_regexp_chunks SETTINGS compile_regular_expressions = 0);
SELECT '[^/]+', (SELECT sum(cityHash64(s, match(s, '[^/]+'), extract(s, '[^/]+'), extractAll(s, '[^/]+'), replaceRegexpOne(s, '[^/]+', '<\\0>'), replaceRegexpAll(s, '[^/]+', '<\\0>'))) FROM t_jit_regexp_chunks)
    = (SELECT sum(cityHash64(s, match(s, '[^/]+'), extract(s, '[^/]+'), extractAll(s, '[^/]+'), replaceRegexpOne(s, '[^/]+', '<\\0>'), replaceRegexpAll(s, '[^/]+', '<\\0>'))) FROM t_jit_regexp_chunks SETTINGS compile_regular_expressions = 0);
SELECT 'x[^a]*$', (SELECT sum(cityHash64(s, match(s, 'x[^a]*$'), extract(s, 'x[^a]*$'), extractAll(s, 'x[^a]*$'), replaceRegexpOne(s, 'x[^a]*$', '<\\0>'), replaceRegexpAll(s, 'x[^a]*$', '<\\0>'))) FROM t_jit_regexp_chunks)
    = (SELECT sum(cityHash64(s, match(s, 'x[^a]*$'), extract(s, 'x[^a]*$'), extractAll(s, 'x[^a]*$'), replaceRegexpOne(s, 'x[^a]*$', '<\\0>'), replaceRegexpAll(s, 'x[^a]*$', '<\\0>'))) FROM t_jit_regexp_chunks SETTINGS compile_regular_expressions = 0);
DROP TABLE t_jit_regexp_chunks;

SELECT '-- many matches in a long invalid row, which is checked once';
SELECT length(extractAll(materialize(concat(repeat('é/', 200000), unhex('FF'))), '[^/]+/')),
    length(replaceRegexpAll(materialize(concat(repeat('é/', 200000), unhex('FF'))), '[^/]+/', ''));

SELECT '-- many matches in a long invalid row, which a run of bytes would read to its end each time';
SELECT length(extractAll(materialize(repeat(unhex('61FF'), 200000)), '[^/]+')),
    length(replaceRegexpAll(materialize(repeat(unhex('61FF'), 200000)), '[^/]+', ''));
