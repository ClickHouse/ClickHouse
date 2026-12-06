-- Tags: no-fasttest
-- no-fasttest: uses base64Encode, which is not built in the fast test.
-- FixedString(N, 'representation'): values are stored as N raw bytes and converted from/to Hex, Base64, Base64URL or Base58 text.

SELECT '-- An invalid key of a Map is an error, also when the lookup column is Nullable';
WITH map(CAST('0000' AS FixedString(2, 'Hex')), 7) AS m SELECT m[arrayJoin(['0000', 'zz', NULL])]; -- { serverError INCORRECT_DATA }
WITH map(CAST('0000' AS FixedString(2, 'Hex')), 7) AS m SELECT m[arrayJoin(['0000', NULL])];

SELECT '-- LowCardinality, null-safe comparison and other spellings of the same bytes';
WITH CAST('6162' AS FixedString(2, 'Hex')) AS x SELECT x = toLowCardinality(arrayJoin(['6162', '6364']));
WITH CAST('6162' AS FixedString(2, 'Hex')) AS x SELECT x = toLowCardinality(arrayJoin(['6162', NULL]));
WITH CAST('6162' AS FixedString(2, 'Hex')) AS x SELECT isNotDistinctFrom(x, arrayJoin(['6162', NULL]));
WITH CAST('abcd' AS FixedString(2, 'Hex')) AS x, CAST('6364' AS FixedString(2, 'Hex')) AS y
SELECT 'ABCD' = x, 'ABCD' IN (x, y), 'ABCD' IN (SELECT x UNION ALL SELECT y);
WITH [CAST('6162' AS FixedString(2, 'Hex'))] AS x, [CAST('6364' AS FixedString(2, 'Hex'))] AS y
SELECT ['6162'] = x, ['6162'] IN (x, y), ['6162'] IN (SELECT x UNION ALL SELECT y);
WITH CAST('abcd' AS FixedString(2, 'Hex')) AS x
SELECT has([toLowCardinality('ABCD')], x), has(['ABCD'], x), countEqual([toLowCardinality('ABCD'), toLowCardinality('abcd')], x), countEqual(['ABCD', 'abcd'], x);
WITH [CAST('6162' AS FixedString(2, 'Hex'))] AS x SELECT has([x], ['6162']), has(materialize([x]), ['6162']);

SELECT '-- A bloom filter index with a set of decoded values';
DROP TABLE IF EXISTS t_fs_bloom_in;
CREATE TABLE t_fs_bloom_in (s String, v UInt64, INDEX idx s TYPE bloom_filter GRANULARITY 1) ENGINE = MergeTree ORDER BY v SETTINGS index_granularity = 1;
INSERT INTO t_fs_bloom_in VALUES ('abcd', 1), ('6364', 2), ('ABCD', 3);
SELECT v FROM t_fs_bloom_in WHERE s IN (SELECT CAST('abcd' AS FixedString(2, 'Hex'))) ORDER BY v SETTINGS use_skip_indexes = 1;
SELECT v FROM t_fs_bloom_in WHERE s IN (SELECT CAST('abcd' AS FixedString(2, 'Hex'))) ORDER BY v SETTINGS use_skip_indexes = 0;
DROP TABLE t_fs_bloom_in;

SELECT '-- JSON';
SELECT hex(j.id) FROM format(JSONEachRow, 'j JSON(id FixedString(2, \'Hex\'))', '{"j":{"id":"6162"}}');
SELECT hex(j.id) FROM format(JSONEachRow, 'j JSON(id FixedString(2, \'Hex\'))', '{"j":{"id":"ab"}}'); -- { serverError INCORRECT_DATA }
SELECT hex(JSONExtract('"6162"', 'FixedString(2, \'Hex\')')), hex(JSONExtract('{"a":"6162"}', 'a', 'LowCardinality(FixedString(2, \'Hex\'))'));

SELECT '-- An empty String is not a valid text, whether it is constant or not, and the NULL rows are skipped';
WITH CAST('0000' AS FixedString(2, 'Hex')) AS x SELECT x = materialize(''); -- { serverError INCORRECT_DATA }
WITH CAST('0000' AS FixedString(2, 'Hex')) AS x SELECT x <= materialize(''); -- { serverError INCORRECT_DATA }
WITH CAST('0000' AS FixedString(2, 'Hex')) AS x SELECT x >= materialize(''); -- { serverError INCORRECT_DATA }
WITH CAST('0000' AS FixedString(2, 'Hex')) AS x SELECT x = arrayJoin(['0000', NULL]);
WITH CAST('0000' AS FixedString(2, 'Hex')) AS x SELECT isNotDistinctFrom(x, arrayJoin(['0000', NULL]));
WITH CAST('0000' AS FixedString(2, 'Hex')) AS x SELECT isDistinctFrom(arrayJoin([NULL, '0000']), x);

SELECT '-- Constants in both domains are not folded in a conjunction';
SELECT s, s = 'ABCD', s = CAST('abcd' AS FixedString(2, 'Hex')), (s = 'ABCD') AND (s = CAST('abcd' AS FixedString(2, 'Hex')))
FROM (SELECT arrayJoin(['ABCD', 'abcd']) AS s) ORDER BY s;

SELECT '-- A Map with String keys is indexed by a FixedString like mapContains and has';
WITH map('ABCD', 7) AS m, CAST('abcd' AS FixedString(2, 'Hex')) AS x SELECT m[x], mapContains(m, x), has(mapKeys(m), x);
WITH map('ABCD', 7, '6364', 8) AS m, CAST('6364' AS FixedString(2, 'Hex')) AS x SELECT m[x], mapContains(m, x), m[materialize(x)];
WITH map('ABCD', 7) AS m, CAST('abcd' AS FixedString(2, 'Hex')) AS x SELECT materialize(m)[x], materialize(m)[materialize(x)], materialize(m)[CAST('6162' AS FixedString(2, 'Hex'))];

SELECT '-- A multi-key IN with a String and a FixedString';
WITH CAST('abcd' AS FixedString(2, 'Hex')) AS x SELECT ('ABCD', 1) = (x, 1), ('ABCD', 1) IN ((x, 1)), ('ABCD', 1) IN (SELECT (x, 1));
WITH CAST('abcd' AS FixedString(2, 'Hex')) AS x SELECT ('ABCD', 1) IN ((x, 1), (x, 2)), ('ABCD', 3) IN ((x, 1), (x, 2));

SELECT '-- IN with a single-element tuple, nested tuples and a list that starts with a String';
WITH CAST('abcd' AS FixedString(2, 'Hex')) AS x
SELECT tuple('ABCD') = tuple(x), tuple('ABCD') IN (tuple(x)), tuple('ABCD') IN (SELECT tuple(x));
WITH CAST('abcd' AS FixedString(2, 'Hex')) AS x SELECT 'ABCD' = x, 'ABCD' IN ('0000', x), 'ABCD' IN (x, '0000');
WITH CAST('abcd' AS FixedString(2, 'Hex')) AS x SELECT (('ABCD', 1), 2) IN (((x, 1), 2));

SELECT '-- LowCardinality dictionary default is not parsed in null-safe comparison and Map lookups';
WITH CAST('6162' AS FixedString(2, 'Hex')) AS x SELECT isNotDistinctFrom(x, toLowCardinality(arrayJoin(['6162', '6364'])));
WITH CAST('6162' AS FixedString(2, 'Hex')) AS x SELECT isNotDistinctFrom(x, toLowCardinality(arrayJoin(['6162', NULL])));
WITH CAST('6162' AS FixedString(2, 'Hex')) AS x SELECT isDistinctFrom(x, toLowCardinality(arrayJoin(['6162', '6364'])));
WITH map(CAST('6162' AS FixedString(2, 'Hex')), 7) AS m SELECT m[toLowCardinality(arrayJoin(['6162', '6364']))];
WITH map(CAST('6162' AS FixedString(2, 'Hex')), 7) AS m SELECT m[toLowCardinality(arrayJoin(['6162', NULL]))];

SELECT '-- Constants are not decoded twice: tuple comparison, query parameters, remote queries';
WITH CAST('AKb' AS FixedString(2, 'Base58')) AS needle
SELECT toString(x), x = needle, (x, 1) = (needle, 1)
FROM (SELECT CAST(arrayJoin(['AKb', 'zz']) AS FixedString(2, 'Base58')) AS x) ORDER BY 1;
SET param_p = 'AKb';
SELECT {p:FixedString(2, 'Base58')}, hex({p:FixedString(2, 'Base58')});
SET param_q = 'ab12';
SELECT hex({q:FixedString(2, 'Hex')}), hex({q:Nullable(FixedString(2, 'Hex'))});
DROP TABLE IF EXISTS t_fs_remote;
CREATE TABLE t_fs_remote (id FixedString(2, 'Base58'), label String) ENGINE = Memory;
INSERT INTO t_fs_remote VALUES ('AKb', 'target'), ('zz', 'other');
SELECT id, label FROM remote('127.0.0.2', currentDatabase(), t_fs_remote) WHERE id = CAST('AKb' AS FixedString(2, 'Base58'));
DROP TABLE t_fs_remote;

SELECT '-- IN with a column on the left, a single Array or Map member and a nullable tuple';
SELECT s IN (CAST('abcd' AS FixedString(2, 'Hex'))) FROM (SELECT arrayJoin(['ABCD', 'abcd', '6364']) AS s);
SELECT s IN (CAST('abcd' AS FixedString(2, 'Hex')), CAST('6364' AS FixedString(2, 'Hex'))), toLowCardinality(s) IN (CAST('abcd' AS FixedString(2, 'Hex')))
FROM (SELECT arrayJoin(['ABCD', 'abcd', '6364', '0000']) AS s);
SELECT s IN (CAST('abcd' AS FixedString(2, 'Hex'))) FROM (SELECT arrayJoin(['ABCD', NULL, '6364'])::Nullable(String) AS s);
SELECT (s, 1) IN ((CAST('abcd' AS FixedString(2, 'Hex')), 1)) FROM (SELECT arrayJoin(['ABCD', 'abcd', '6364']) AS s);
WITH CAST('abcd' AS FixedString(2, 'Hex')) AS x SELECT ['ABCD'] = [x], ['ABCD'] IN ([x]), ['ABCD'] IN ([x], [x]), ['ABCD'] IN (SELECT [x]);
WITH CAST('abcd' AS FixedString(2, 'Hex')) AS x SELECT map('ABCD', 1) = map(x, 1), map('ABCD', 1) IN (map(x, 1)), map('ABCD', 1) IN (SELECT map(x, 1));
WITH CAST('abcd' AS FixedString(2, 'Hex')) AS x SELECT CAST(('ABCD', 1) AS Nullable(Tuple(String, UInt8))) IN ((x, 1));

SELECT '-- A nullable tuple is compared without its NULL rows';
WITH CAST('6162' AS FixedString(2, 'Hex')) AS x SELECT tuple(x) = arrayJoin([tuple('6162'), NULL]);
WITH CAST('6162' AS FixedString(2, 'Hex')) AS x SELECT isNotDistinctFrom(tuple(x), arrayJoin([tuple('6162'), NULL]));

SELECT '-- IN with a subquery of Strings parses them as the text representation';
DROP TABLE IF EXISTS t_fs_subquery;
CREATE TABLE t_fs_subquery (id FixedString(2, 'Hex'), v UInt8) ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;
INSERT INTO t_fs_subquery VALUES ('abcd', 1), ('6364', 2), ('0000', 3), ('ffff', 4);
SELECT v FROM t_fs_subquery WHERE id IN (SELECT 'ABCD');
SELECT v FROM t_fs_subquery WHERE id IN (SELECT 'abcd');
SELECT v FROM t_fs_subquery WHERE id IN (SELECT arrayJoin(['ABCD', '0000'])) ORDER BY v;
SELECT v FROM t_fs_subquery WHERE id IN (SELECT arrayJoin(['ABCD', NULL])::Nullable(String));
SELECT v FROM t_fs_subquery WHERE (id, v) IN (SELECT 'ABCD', 1);
SELECT v FROM t_fs_subquery WHERE id IN (SELECT 'ABCD' UNION ALL SELECT '6364') ORDER BY v;
SELECT v FROM t_fs_subquery WHERE id NOT IN (SELECT 'ABCD') ORDER BY v;
SELECT v FROM t_fs_subquery WHERE id IN (SELECT toLowCardinality('ABCD'));
SELECT CAST('abcd' AS FixedString(2, 'Hex')) IN (SELECT 'ABCD'), CAST('abcd' AS FixedString(2, 'Hex')) IN (SELECT 'abcd');
SELECT v FROM t_fs_subquery WHERE id IN (SELECT 'zz'); -- { serverError INCORRECT_DATA }
DROP TABLE t_fs_subquery;

SELECT '-- transform and CASE match by the bytes in both directions';
WITH CAST('abcd' AS FixedString(2, 'Hex')) AS x
SELECT CASE x WHEN 'ABCD' THEN 'yes' ELSE 'no' END, CASE 'ABCD' WHEN x THEN 'yes' ELSE 'no' END, CASE '6364' WHEN x THEN 'yes' ELSE 'no' END;
WITH CAST('abcd' AS FixedString(2, 'Hex')) AS x SELECT transform('ABCD', [x], [1], 0), transform('6364', [x], ['a'], 'unchanged');
SELECT transform(s, [CAST('abcd' AS FixedString(2, 'Hex'))], ['hit'], 'miss') FROM (SELECT arrayJoin(['ABCD', 'abcd', '6364']) AS s);
SELECT transform(s, [CAST('abcd' AS FixedString(2, 'Hex'))], ['hit'], 'miss') FROM (SELECT arrayJoin(['ABCD', NULL, '6364'])::Nullable(String) AS s);
SELECT transform(toLowCardinality(s), [CAST('abcd' AS FixedString(2, 'Hex'))], ['hit'], 'miss') FROM (SELECT arrayJoin(['ABCD', '6364']) AS s);
SELECT transform(s, [CAST('abcd' AS FixedString(2, 'Hex'))], ['hit']) FROM (SELECT arrayJoin(['ABCD', '6364']) AS s);

SELECT '-- the set of a subquery depends on the type of the left side';
SELECT CAST('abcd' AS FixedString(2, 'Hex')) IN (SELECT 'ABCD') AS h, 'abcd' IN (SELECT 'ABCD') AS s;
SELECT 'abcd' IN (SELECT 'ABCD') AS s, CAST('abcd' AS FixedString(2, 'Hex')) IN (SELECT 'ABCD') AS h;

SELECT '-- IN with a subquery of Array, Map and Tuple values';
WITH CAST('abcd' AS FixedString(2, 'Hex')) AS x SELECT [x] IN (SELECT ['ABCD']), map(x, 1) IN (SELECT map('ABCD', 1)), tuple(x) IN (SELECT tuple('ABCD'));
WITH CAST('abcd' AS FixedString(2, 'Hex')) AS x SELECT [x] IN (SELECT ['zz']); -- { serverError INCORRECT_DATA }

SELECT '-- invalid text is an error and is not a NULL';
SELECT has([CAST('0000' AS FixedString(2, 'Hex')), NULL], s) FROM (SELECT arrayJoin(['zz', '0000'])::Nullable(String) AS s); -- { serverError INCORRECT_DATA }
SELECT has([CAST('0000' AS FixedString(2, 'Hex')), NULL], s) FROM (SELECT arrayJoin(['0000', NULL, '6364'])::Nullable(String) AS s);
SELECT CAST(NULL AS Nullable(FixedString(2, 'Hex'))) IN (SELECT toNullable('zz')) SETTINGS transform_null_in = 1; -- { serverError INCORRECT_DATA }
SELECT CAST(NULL AS Nullable(FixedString(2, 'Hex'))) IN (SELECT CAST(NULL AS Nullable(String))) SETTINGS transform_null_in = 1;
SELECT transform(s, [CAST('abcd' AS FixedString(2, 'Hex'))], ['hit'], 'miss') FROM (SELECT arrayJoin(['ABCD', 'zz'])::Nullable(String) AS s); -- { serverError INCORRECT_DATA }

SELECT '-- invalid text is an error in array functions, array comparison and join keys';
SELECT hasAny([CAST(NULL AS Nullable(FixedString(2, 'Hex')))], [toNullable('zz')]); -- { serverError INCORRECT_DATA }
SELECT hasAll([CAST(NULL AS Nullable(FixedString(2, 'Hex')))], [toNullable('zz')]); -- { serverError INCORRECT_DATA }
SELECT hasSubstr([CAST(NULL AS Nullable(FixedString(2, 'Hex')))], [toNullable('zz')]); -- { serverError INCORRECT_DATA }
SELECT [CAST(NULL AS Nullable(FixedString(2, 'Hex')))] = [toNullable('zz')]; -- { serverError INCORRECT_DATA }
SELECT hasAny([CAST('abcd' AS Nullable(FixedString(2, 'Hex'))), NULL], [toNullable('ABCD')]), hasAny([CAST(NULL AS Nullable(FixedString(2, 'Hex')))], [CAST(NULL AS Nullable(String))]);
SELECT [CAST('abcd' AS Nullable(FixedString(2, 'Hex')))] = [toNullable('ABCD')];
SELECT count() FROM (SELECT CAST(NULL AS Nullable(FixedString(2, 'Hex'))) AS k) a INNER JOIN (SELECT toNullable('zz') AS k) b ON isNotDistinctFrom(a.k, b.k); -- { serverError INCORRECT_DATA }
SELECT count() FROM (SELECT CAST(NULL AS Nullable(FixedString(2, 'Hex'))) AS k) a INNER JOIN (SELECT toNullable('zz') AS k) b ON isNotDistinctFrom(a.k, b.k) SETTINGS query_plan_use_new_logical_join_step = 0; -- { serverError INCORRECT_DATA }
SELECT count() FROM (SELECT CAST('abcd' AS Nullable(FixedString(2, 'Hex'))) AS k) a INNER JOIN (SELECT toNullable('ABCD') AS k) b ON isNotDistinctFrom(a.k, b.k);
SELECT count() FROM (SELECT CAST(NULL AS Nullable(FixedString(2, 'Hex'))) AS k) a INNER JOIN (SELECT CAST(NULL AS Nullable(String)) AS k) b ON isNotDistinctFrom(a.k, b.k);

SELECT '-- IN with a Set table';
DROP TABLE IF EXISTS t_fs_set_string;
DROP TABLE IF EXISTS t_fs_set_fs;
CREATE TABLE t_fs_set_string (s String) ENGINE = Set;
CREATE TABLE t_fs_set_fs (s FixedString(2, 'Hex')) ENGINE = Set;
INSERT INTO t_fs_set_string VALUES ('ABCD');
INSERT INTO t_fs_set_fs VALUES ('ABCD');
WITH CAST('abcd' AS FixedString(2, 'Hex')) AS x SELECT x IN t_fs_set_string; -- { serverError UNSUPPORTED_METHOD }
WITH CAST('abcd' AS FixedString(2, 'Hex')) AS x SELECT x IN t_fs_set_fs;
SELECT 'ABCD' IN t_fs_set_string;
DROP TABLE t_fs_set_string;
DROP TABLE t_fs_set_fs;

SELECT '-- NULL rows in if, multiIf, CASE, ifNull and array';
SELECT if(i = 0, CAST('abcd' AS FixedString(2, 'Hex')), s) FROM VALUES('i UInt8, s Nullable(String)', (0, 'ABCD'), (1, NULL));
SELECT multiIf(i = 0, CAST('abcd' AS FixedString(2, 'Hex')), s) FROM VALUES('i UInt8, s Nullable(String)', (0, 'ABCD'), (1, NULL));
SELECT CASE WHEN i = 0 THEN CAST('abcd' AS FixedString(2, 'Hex')) ELSE s END FROM VALUES('i UInt8, s Nullable(String)', (0, 'ABCD'), (1, NULL));
SELECT if(i = 0, CAST('abcd' AS FixedString(2, 'Hex')), s) FROM VALUES('i UInt8, s Nullable(String)', (0, 'ABCD'), (1, NULL)) SETTINGS short_circuit_function_evaluation = 'force_enable';
SELECT ifNull(s, CAST('abcd' AS FixedString(2, 'Hex'))) FROM VALUES('s Nullable(String)', ('ABCD'), (NULL));
SELECT [CAST('abcd' AS FixedString(2, 'Hex')), s] FROM VALUES('s Nullable(String)', ('ABCD'), (NULL));
SELECT array(CAST('abcd' AS FixedString(2, 'Hex')), s) FROM VALUES('s Nullable(String)', ('ABCD'), (NULL), ('zz')); -- { serverError INCORRECT_DATA }

SELECT '-- IN with a Set table of FixedString and a String probe';
DROP TABLE IF EXISTS t_fs_set_probe;
CREATE TABLE t_fs_set_probe (id FixedString(2, 'Hex')) ENGINE = Set;
INSERT INTO t_fs_set_probe VALUES ('abcd');
SELECT 'ABCD' IN t_fs_set_probe, 'abcd' IN t_fs_set_probe, '6364' IN t_fs_set_probe;
DROP TABLE t_fs_set_probe;

SELECT '-- IN rejects the FixedString types that = rejects';
SELECT CAST('AKb' AS FixedString(2, 'Base58')) IN (CAST('7a7a' AS FixedString(2, 'Hex'))); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT CAST('AKb' AS FixedString(2, 'Base58')) IN (SELECT CAST('7a7a' AS FixedString(2, 'Hex'))); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT [CAST('AKb' AS FixedString(2, 'Base58'))] IN ([CAST('7a7a' AS FixedString(2, 'Hex'))]); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT CAST('7a7a' AS FixedString(2, 'Hex')) IN (CAST('7a7a' AS FixedString(2, 'Hex')), toFixedString('zz', 2));

SELECT '-- A LowCardinality constant sent to a shard keeps its value';
DROP TABLE IF EXISTS t_fs_remote_lc;
CREATE TABLE t_fs_remote_lc (id FixedString(2, 'Base58'), label String) ENGINE = Memory;
INSERT INTO t_fs_remote_lc VALUES ('AKb', 'target'), ('zz', 'other');
SELECT id, label FROM t_fs_remote_lc WHERE id = CAST('AKb' AS LowCardinality(FixedString(2, 'Base58')));
SELECT id, label FROM remote('127.0.0.2', currentDatabase(), t_fs_remote_lc) WHERE id = CAST('AKb' AS LowCardinality(FixedString(2, 'Base58')));
DROP TABLE t_fs_remote_lc;

SELECT '-- IN a subquery that returns one tuple of several elements';
WITH CAST('abcd' AS FixedString(2, 'Hex')) AS x SELECT (x, 1) = ('ABCD', 1), (x, 1) IN (('ABCD', 1)), (x, 1) IN (SELECT ('ABCD', 1)), (x, 1) IN (SELECT 'ABCD', 1);

SELECT '-- IN a Set table with a composite key that holds a String';
DROP TABLE IF EXISTS t_fs_set_composite;
CREATE TABLE t_fs_set_composite (id Array(Tuple(String, FixedString(2, 'Hex')))) ENGINE = Set;
INSERT INTO t_fs_set_composite VALUES ([('ABCD', '6364')]);
WITH [(CAST('abcd' AS FixedString(2, 'Hex')), '6364')] AS x SELECT x IN t_fs_set_composite; -- { serverError UNSUPPORTED_METHOD }
DROP TABLE t_fs_set_composite;

SELECT '-- ALTER a FixedString key to LowCardinality(FixedString)';
DROP TABLE IF EXISTS t_fs_alter_lc;
CREATE TABLE t_fs_alter_lc (id FixedString(2)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_fs_alter_lc VALUES ('ab');
ALTER TABLE t_fs_alter_lc MODIFY COLUMN id LowCardinality(FixedString(2));
SELECT id, toTypeName(id) FROM t_fs_alter_lc;
DROP TABLE t_fs_alter_lc;

SELECT '-- Short-circuit of a conditional function converts only the rows that the result takes';
SELECT if(s = '6162', CAST('6162' AS FixedString(2, 'Hex')), lower(s)) FROM (SELECT arrayJoin(['6162', '6364']) AS s);
SELECT if(s = '6162', lower(s), CAST('6162' AS FixedString(2, 'Hex'))) FROM (SELECT arrayJoin(['6162', '6364']) AS s);
SELECT multiIf(s = '6162', CAST('6162' AS FixedString(2, 'Hex')), s = 'zz', CAST('6161' AS FixedString(2, 'Hex')), lower(s)) FROM (SELECT arrayJoin(['6162', '6364']) AS s);
SELECT CASE WHEN s = '6162' THEN CAST('6162' AS FixedString(2, 'Hex')) ELSE lower(s) END FROM (SELECT arrayJoin(['6162', '6364']) AS s);
SELECT if(s = '6162', CAST('6162' AS FixedString(2, 'Hex')), lower(s)) FROM (SELECT arrayJoin(['6162', '6364']) AS s) SETTINGS short_circuit_function_evaluation = 'disable';
SELECT if(s = '6162', CAST('6162' AS FixedString(2, 'Hex')), lower(s)) FROM (SELECT arrayJoin(['6162', 'zz']) AS s); -- { serverError INCORRECT_DATA }
SELECT multiIf(s = '6162', CAST('6162' AS FixedString(2, 'Hex')), s = '6364', CAST('6161' AS FixedString(2, 'Hex')), lower(s)) FROM (SELECT arrayJoin(['6162', '6364', 'zz']) AS s); -- { serverError INCORRECT_DATA }
SELECT multiIf(c, CAST('6162' AS FixedString(2, 'Hex')), c2, CAST('6161' AS FixedString(2, 'Hex')), lower(s)) FROM VALUES('c Nullable(UInt8), c2 UInt8, s String', (1, 0, 'x'), (NULL, 1, 'y'), (NULL, 0, '6364'), (0, 0, '6465'));

SELECT '-- A typed identifier as a parameter of an aggregate function';
SELECT groupArrayInsertAt(CAST('AKb' AS FixedString(2, 'Base58')), 2)(CAST('zz' AS FixedString(2, 'Base58')), 1);
SELECT groupArrayInsertAt('AKb', 2)(CAST('zz' AS FixedString(2, 'Base58')), 1);

SELECT '-- The values table function with a nested String';
SELECT * FROM values('v Array(String)', [CAST('6162' AS FixedString(2, 'Hex'))]);
SELECT * FROM values('v Tuple(String, UInt8)', (CAST('6162' AS FixedString(2, 'Hex')), 1));
SELECT CAST([CAST('6162' AS FixedString(2, 'Hex'))] AS Array(String));

SELECT '-- A JOIN keeps the trailing zero byte of an invalid text';
SELECT count() FROM (SELECT CAST('6162' AS FixedString(2, 'Hex')) AS k) AS a INNER JOIN (SELECT '6162\0' AS k) AS b ON a.k = b.k; -- { serverError INCORRECT_DATA }
SELECT CAST('6162' AS FixedString(2, 'Hex')) = '6162\0'; -- { serverError INCORRECT_DATA }
SELECT count() FROM (SELECT CAST('6162' AS FixedString(2, 'Hex')) AS k) AS a INNER JOIN (SELECT '6162' AS k) AS b ON a.k = b.k;

SELECT '-- Map and transform reject FixedString types with different representations';
WITH CAST('AKb' AS FixedString(2, 'Base58')) AS a, CAST('7a7a' AS FixedString(2, 'Hex')) AS b SELECT map(a, 7)[b]; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
WITH CAST('AKb' AS FixedString(2, 'Base58')) AS a, CAST('7a7a' AS FixedString(2, 'Hex')) AS b SELECT transform(a, [b], [1], 0); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
WITH CAST('AKb' AS FixedString(2, 'Base58')) AS a SELECT map(a, 7)[a], transform(a, [a], [1], 0), map(a, 7)['AKb'], transform('AKb', [a], [1], 0);

SELECT '-- transform with composite probes holding a String that faces a represented FixedString';
WITH CAST('abcd' AS FixedString(2, 'Hex')) AS x SELECT transform(tuple('ABCD'), [tuple(x)], [1], 0), transform(tuple(x), [tuple('ABCD')], [1], 0), tuple('ABCD') = tuple(x);
WITH CAST('abcd' AS FixedString(2, 'Hex')) AS x SELECT transform(['ABCD'], [[x]], [1], 0), transform([x], [['ABCD']], [1], 0), ['ABCD'] = [x];
WITH CAST('abcd' AS FixedString(2, 'Hex')) AS x SELECT transform(map('ABCD', 1), [map(x, 1)], [1], 0), transform(map(x, 1), [map('ABCD', 1)], [1], 0), map('ABCD', 1) = map(x, 1);
WITH CAST('abcd' AS FixedString(2, 'Hex')) AS x SELECT transform(s, [tuple(x)], [1], 0) FROM (SELECT arrayJoin([tuple('ABCD'), tuple('abcd'), tuple('6364')]) AS s);
WITH CAST('abcd' AS FixedString(2, 'Hex')) AS x SELECT transform(s, [[x]], [1], 0) FROM (SELECT arrayJoin([['ABCD'], ['abcd'], ['6364']]) AS s);

SELECT '-- Conjunction of comparisons with nested Strings';
WITH [CAST('abcd' AS FixedString(2, 'Hex'))] AS x SELECT s = ['ABCD'], s = x, s = ['ABCD'] AND s = x FROM (SELECT arrayJoin([['ABCD'], ['abcd']]) AS s);
WITH [CAST('abcd' AS FixedString(2, 'Hex'))] AS x SELECT s FROM (SELECT arrayJoin([['ABCD'], ['abcd']]) AS s) WHERE s = ['ABCD'] AND s = x;
