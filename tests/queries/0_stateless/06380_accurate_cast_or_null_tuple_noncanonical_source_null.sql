-- accurateCastOrNull of a tuple must keep a NULL element whose source null flag is a nonzero byte other than 1.
-- https://github.com/ClickHouse/ClickHouse/issues/145524

SELECT accurateCastOrNull(tuple(if(materialize(1), NULL, toUInt8(1))), 'Tuple(Variant(UInt8, String))'), accurateCastOrNull(tuple(if(materialize(2), NULL, toUInt8(1))), 'Tuple(Variant(UInt8, String))');
SELECT accurateCastOrNull(tuple(if(materialize(2), NULL, toUInt8(1))), 'Tuple(Dynamic)');
SELECT accurateCastOrNull(tuple(if(materialize(2), NULL, toUInt8(1))), 'Tuple(LowCardinality(Nullable(String)))');
SELECT accurateCastOrNull(tuple(if(materialize(2), NULL, toUInt8(1))), 'Nullable(Tuple(Variant(UInt8, String)))');

SELECT tuple(if(materialize(2), NULL, 1)) IN (SELECT tuple(NULL)) SETTINGS transform_null_in = 1;
SELECT number, t, t IN (SELECT tuple(toUInt8(5))) FROM (SELECT number, if(number = 0, NULL, tuple(if(toUInt8(number - 1), NULL, toUInt8(5)))) AS t FROM numbers(4)) SETTINGS transform_null_in = 1;
