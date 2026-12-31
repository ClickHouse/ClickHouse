-- accurateCastOrNull / accurateCastOrDefault from a Variant or Dynamic must convert an Enum alternative
-- even when the Enum has no element with value 0. https://github.com/ClickHouse/ClickHouse/issues/132404

SELECT 'dynamic', accurateCastOrNull(CAST(materialize('b'::Enum8('a' = 1, 'b' = 2)), 'Dynamic'), 'String');
SELECT 'variant', accurateCastOrNull(CAST(materialize('b'::Enum8('a' = 1, 'b' = 2)), 'Variant(Enum8(\'a\' = 1, \'b\' = 2), UInt64)'), 'String');
SELECT 'shared variant', accurateCastOrNull(CAST(materialize('b'::Enum8('a' = 1, 'b' = 2)), 'Dynamic(max_types = 0)'), 'String');

SELECT 'or default', accurateCastOrDefault(CAST(materialize('b'::Enum8('a' = 1, 'b' = 2)), 'Variant(Enum8(\'a\' = 1, \'b\' = 2), UInt64)'), 'String', 'fallback');
SELECT 'or default no fallback', accurateCastOrDefault(CAST(materialize('b'::Enum8('a' = 1, 'b' = 2)), 'Variant(Enum8(\'a\' = 1, \'b\' = 2), UInt64)'), 'String');

SELECT 'enum16', accurateCastOrNull(CAST(materialize('y'::Enum16('x' = 1000, 'y' = 2000)), 'Dynamic'), 'String');
SELECT 'negative first value', accurateCastOrNull(CAST(materialize('o'::Enum8('m' = -3, 'o' = 4)), 'Dynamic'), 'String');

SELECT 'tuple element', accurateCastOrNull(tuple(CAST(materialize('b'::Enum8('a' = 1, 'b' = 2)), 'Dynamic')), 'Nullable(Tuple(String))');
SELECT 'tuple element low cardinality', accurateCastOrNull(tuple(CAST(materialize('b'::Enum8('a' = 1, 'b' = 2)), 'Dynamic')), 'Nullable(Tuple(LowCardinality(String)))');

SELECT 'fixed string', accurateCastOrNull(CAST(materialize('b'::Enum8('a' = 1, 'b' = 2)), 'Dynamic'), 'FixedString(1)');
SELECT 'fixed string too long', accurateCastOrNull(CAST(materialize('long'::Enum8('a' = 1, 'long' = 2)), 'Dynamic'), 'FixedString(1)');
SELECT 'fixed string too long or default', accurateCastOrDefault(CAST(materialize('long'::Enum8('a' = 1, 'long' = 2)), 'Variant(Enum8(\'a\' = 1, \'long\' = 2), UInt64)'), 'FixedString(1)', toFixedString('?', 1));

SELECT 'mixed or null', accurateCastOrNull(v, 'String') FROM (SELECT arrayJoin([CAST('b'::Enum8('a' = 1, 'b' = 2), 'Variant(Enum8(\'a\' = 1, \'b\' = 2), UInt64)'), CAST(5::UInt64, 'Variant(Enum8(\'a\' = 1, \'b\' = 2), UInt64)'), NULL]) AS v);
SELECT 'mixed or default', accurateCastOrDefault(v, 'String', 'fallback') FROM (SELECT arrayJoin([CAST('b'::Enum8('a' = 1, 'b' = 2), 'Variant(Enum8(\'a\' = 1, \'b\' = 2), UInt64)'), CAST(5::UInt64, 'Variant(Enum8(\'a\' = 1, \'b\' = 2), UInt64)'), NULL]) AS v);

-- Controls: an Enum with a 0 element, and an alternative that cannot be converted.
SELECT 'zero element', accurateCastOrNull(CAST(materialize('a'::Enum8('z' = 0, 'a' = 1)), 'Dynamic'), 'String');
SELECT 'zero element fixed string', accurateCastOrNull(CAST(materialize('a'::Enum8('long' = -1, 'a' = 0)), 'Dynamic'), 'FixedString(1)');
SELECT 'zero element fixed string too long', accurateCastOrNull(CAST(materialize('long'::Enum8('a' = -1, 'long' = 0)), 'Dynamic'), 'FixedString(1)');
SELECT 'zero element date', accurateCastOrNull(d, 'Date'), accurateCastOrDefault(d, 'Date', toDate('2000-01-01')) FROM (SELECT CAST(materialize('epoch'::Enum8('before' = -1, 'epoch' = 0)), 'Dynamic') AS d) SETTINGS date_time_overflow_behavior = 'throw';
SELECT 'no zero element date', accurateCastOrNull(CAST(materialize('after'::Enum8('before' = -1, 'after' = 1)), 'Dynamic'), 'Date') SETTINGS date_time_overflow_behavior = 'throw';
SELECT 'not convertible', accurateCastOrNull(v, 'UInt64') FROM (SELECT arrayJoin([CAST([1]::Array(UInt8), 'Variant(Array(UInt8), Enum8(\'a\' = 1))'), CAST('a'::Enum8('a' = 1), 'Variant(Array(UInt8), Enum8(\'a\' = 1))')]) AS v);
