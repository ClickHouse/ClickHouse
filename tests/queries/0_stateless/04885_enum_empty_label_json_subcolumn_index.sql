-- Tags: no-fasttest, no-parallel-replicas
-- Tag no-fasttest: fasttest builds with ENABLE_LIBRARIES=0, which leaves the `JSON` type no JSON parser
-- Tag no-parallel-replicas: a `Dynamic` constant holding an `Enum` is sent to remote replicas as its bare number, https://github.com/ClickHouse/ClickHouse/issues/119745
-- A `JSONAllPaths` index may skip a granule that lacks the path only when the comparison does not
-- hold on the value a missing path produces. An `Enum` constant carries its labels in its own
-- type and the comparison uses the label, so an empty label is that value and nothing may be skipped.
-- The same holds for a `FixedString` operand on either side: the comparison ignores trailing zero
-- padding, and a `FixedString` reads its full width of zero bytes where the path is missing, so an
-- all-zero constant is that value too.

-- Keep the casts non-nullable: a `Nullable` cast reads NULL where the path is missing.
SET cast_keep_nullable = 0;

DROP TABLE IF EXISTS t_json_bf;
DROP TABLE IF EXISTS t_json_tokenbf;
DROP TABLE IF EXISTS t_json_tuple;
DROP TABLE IF EXISTS t_json_default;
DROP TABLE IF EXISTS t_json_cast;
DROP TABLE IF EXISTS t_json_cast_tokenbf;

CREATE TABLE t_json_bf (id UInt64, data JSON, INDEX idx JSONAllPaths(data) TYPE bloom_filter(0.001) GRANULARITY 1)
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;
CREATE TABLE t_json_tokenbf (id UInt64, data JSON, INDEX idx JSONAllPaths(data) TYPE tokenbf_v1(256, 2, 0) GRANULARITY 1)
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;

INSERT INTO t_json_bf      VALUES (1, '{"alpha":"x"}'), (2, '{"beta":"y"}'), (3, '{"alpha":""}'), (4, '{}');
INSERT INTO t_json_tokenbf VALUES (1, '{"alpha":"x"}'), (2, '{"beta":"y"}'), (3, '{"alpha":""}'), (4, '{}');

-- Ids 2 and 4 carry no `alpha` path, so the non-nullable `String` subcolumn reads as '' and they match.
SELECT arraySort(groupArray(id)) FROM t_json_bf      WHERE data.alpha::String = CAST('', 'Enum8('''' = 3)');
SELECT arraySort(groupArray(id)) FROM t_json_tokenbf WHERE data.alpha::String = CAST('', 'Enum8('''' = 3)');

-- A `Variant` or `Dynamic` constant reaches index analysis as a bare value that no longer names the
-- alternative it came from, so it cannot be compared and nothing may be skipped.
SELECT arraySort(groupArray(id)) FROM t_json_bf WHERE data.alpha::String = CAST('', 'Variant(Enum8('''' = 3))');
SELECT arraySort(groupArray(id)) FROM t_json_bf WHERE data.alpha::String = CAST(CAST('', 'Enum8('''' = 3)'), 'Dynamic');

SELECT arraySort(groupArray(id)) FROM t_json_bf WHERE data.alpha::String = '';

-- A non-empty label differs from the default, so each index stays usable and keeps pruning;
-- `force_data_skipping_indices` throws when it does not.
SELECT arraySort(groupArray(id)) FROM t_json_bf      WHERE data.alpha::String = CAST('7', 'Enum8(''7'' = 3)') SETTINGS force_data_skipping_indices = 'idx';
SELECT arraySort(groupArray(id)) FROM t_json_tokenbf WHERE data.alpha::String = CAST('7', 'Enum8(''7'' = 3)') SETTINGS force_data_skipping_indices = 'idx';

-- A `Tuple` key expression reads its own default at every element position, so a nested empty `Enum`
-- label is that value too and the same rule applies one level down.
CREATE TABLE t_json_tuple (id UInt64, data JSON, INDEX idx JSONAllPaths(data) TYPE bloom_filter(0.001) GRANULARITY 1)
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;

INSERT INTO t_json_tuple VALUES (1, '{"alpha":"(''x'')"}'), (2, '{"beta":"y"}'), (3, '{"alpha":"('''')"}'), (4, '{}');

-- Ids 2 and 4 carry no `alpha` path, so the non-nullable `Tuple(String)` reads as `('')` and they match.
SELECT arraySort(groupArray(id)) FROM t_json_tuple WHERE data.alpha::Tuple(String) = tuple(CAST('', 'Enum8('''' = 3)'));

-- The same holds one level down: the element types are walked, and a nested `Dynamic` still names no
-- alternative.
SELECT arraySort(groupArray(id)) FROM t_json_tuple WHERE data.alpha::Tuple(String) = tuple(CAST(CAST('', 'Enum8('''' = 3)'), 'Dynamic'));

-- A tuple constant that differs from that default leaves the index usable.
SELECT arraySort(groupArray(id)) FROM t_json_tuple WHERE data.alpha::Tuple(String) = tuple('x') SETTINGS force_data_skipping_indices = 'idx';

-- An all-zero `FixedString` constant equals the empty `String` a missing path reads, so ids 2 and 4
-- match and nothing may be skipped. Its `Nullable` and `LowCardinality` wrappers compare the same way.
SELECT arraySort(groupArray(id)) FROM t_json_bf      WHERE data.alpha::String = CAST('', 'FixedString(4)');
SELECT arraySort(groupArray(id)) FROM t_json_tokenbf WHERE data.alpha::String = CAST('', 'FixedString(4)');
SELECT arraySort(groupArray(id)) FROM t_json_bf      WHERE data.alpha::String = CAST('', 'LowCardinality(FixedString(4))');
SELECT arraySort(groupArray(id)) FROM t_json_bf      WHERE data.alpha::String = CAST('', 'Nullable(FixedString(4))');

-- A non-empty constant differs from that value, so the index stays usable and keeps pruning.
SELECT arraySort(groupArray(id)) FROM t_json_bf WHERE data.alpha::String = CAST('x', 'FixedString(1)') SETTINGS force_data_skipping_indices = 'idx';

-- A `FixedString` key expression reads its full width of zero bytes where the path is missing, which
-- the comparison finds equal to an all-zero constant of any width.
SELECT arraySort(groupArray(id)) FROM t_json_bf WHERE data.alpha::FixedString(4) = CAST('', 'FixedString(4)');
SELECT arraySort(groupArray(id)) FROM t_json_bf WHERE data.alpha::FixedString(4) = CAST('', 'FixedString(6)');

-- Each element of a composite reads its own default, so a nested `FixedString` carries the same value.
SELECT arraySort(groupArray(id)) FROM t_json_tuple WHERE data.alpha::Tuple(FixedString(4)) = tuple('');

-- A nested non-empty `Enum` label differs from that value, so the index prunes here as well.
SELECT arraySort(groupArray(id)) FROM t_json_tuple WHERE data.alpha::Tuple(String) = tuple(CAST('7', 'Enum8(''7'' = 3)')) SETTINGS force_data_skipping_indices = 'idx';

-- A missing path reads as the default of the type, which is the first member for an `Enum` even when
-- another member is 0, and 1970-01-01 for a `Date32`, so ids 2 and 4 match at the top level and nested.
CREATE TABLE t_json_default (id UInt64, data JSON, INDEX idx JSONAllPaths(data) TYPE bloom_filter(0.001) GRANULARITY 1)
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;

INSERT INTO t_json_default VALUES
    (1, '{"alpha":"first","gamma":"(''first'')","delta":"2000-01-01"}'), (2, '{"beta":"y"}'),
    (3, '{"alpha":"zero","gamma":"(''zero'')","delta":"1970-01-01"}'), (4, '{}');

SELECT arraySort(groupArray(id)) FROM t_json_default WHERE data.alpha::Enum8('first' = -1, 'zero' = 0) = 'first';
SELECT arraySort(groupArray(id)) FROM t_json_default WHERE data.gamma::Tuple(Enum8('first' = -1, 'zero' = 0)) = tuple(CAST('first', 'Enum8(''first'' = -1, ''zero'' = 0)'));
SELECT arraySort(groupArray(id)) FROM t_json_default WHERE data.delta::Date32 = toDate32('1970-01-01');
SELECT arraySort(groupArray(id)) FROM t_json_default WHERE data.alpha::Enum8('first' = -1, 'zero' = 0) IN ('first');

-- The member that is 0 is not that value, so the index stays usable and keeps pruning.
SELECT arraySort(groupArray(id)) FROM t_json_default WHERE data.alpha::Enum8('first' = -1, 'zero' = 0) = 'zero' SETTINGS force_data_skipping_indices = 'idx';
SELECT arraySort(groupArray(id)) FROM t_json_default WHERE data.alpha::Enum8('first' = -1, 'zero' = 0) IN ('zero') SETTINGS force_data_skipping_indices = 'idx';

-- A typed subcolumn that cannot be NULL reads the default of its type where the path is missing, and a
-- `CAST` over it converts that value: `[]` becomes the string '[]', which is not NULL, so ids 2 and 4 match.
CREATE TABLE t_json_cast (id UInt64, data JSON, INDEX idx JSONAllPaths(data) TYPE bloom_filter(0.001) GRANULARITY 1)
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;
CREATE TABLE t_json_cast_tokenbf (id UInt64, data JSON, INDEX idx JSONAllPaths(data) TYPE tokenbf_v1(256, 2, 0) GRANULARITY 1)
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;

INSERT INTO t_json_cast VALUES (1, '{"alpha":[1,2]}'), (2, '{"beta":"y"}'), (3, '{"alpha":[3]}'), (4, '{}');
INSERT INTO t_json_cast_tokenbf SELECT * FROM t_json_cast;

SELECT arraySort(groupArray(id)) FROM t_json_cast         WHERE CAST(data.alpha.:`Array(Nullable(Int64))`, 'String') = '[]';
SELECT arraySort(groupArray(id)) FROM t_json_cast_tokenbf WHERE CAST(data.alpha.:`Array(Nullable(Int64))`, 'String') = '[]';
SELECT arraySort(groupArray(id)) FROM t_json_cast         WHERE CAST(data.alpha.:`Array(Nullable(Int64))`, 'String') IN ('[]');
SELECT arraySort(groupArray(id)) FROM t_json_cast         WHERE isNotNull(CAST(data.alpha.:`Array(Nullable(Int64))`, 'Nullable(String)'));
SELECT arraySort(groupArray(id)) FROM t_json_cast_tokenbf WHERE isNotNull(CAST(data.alpha.:`Array(Nullable(Int64))`, 'Nullable(String)'));

-- A constant that differs from that value leaves the index usable, and so does a key that reads NULL.
SELECT arraySort(groupArray(id)) FROM t_json_cast         WHERE CAST(data.alpha.:`Array(Nullable(Int64))`, 'String') = '[3]' SETTINGS force_data_skipping_indices = 'idx';
SELECT arraySort(groupArray(id)) FROM t_json_cast_tokenbf WHERE CAST(data.alpha.:`Array(Nullable(Int64))`, 'String') = '[3]' SETTINGS force_data_skipping_indices = 'idx';
SELECT arraySort(groupArray(id)) FROM t_json_cast         WHERE CAST(data.alpha.:`Array(Nullable(Int64))`, 'String') IN ('[3]') SETTINGS force_data_skipping_indices = 'idx';
SELECT arraySort(groupArray(id)) FROM t_json_cast         WHERE isNotNull(data.alpha) SETTINGS force_data_skipping_indices = 'idx';

DROP TABLE t_json_bf;
DROP TABLE t_json_tokenbf;
DROP TABLE t_json_tuple;
DROP TABLE t_json_default;
DROP TABLE t_json_cast;
DROP TABLE t_json_cast_tokenbf;
