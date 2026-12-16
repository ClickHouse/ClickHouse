select CAST('42', 'Variant(String, UInt64)') as v, variantType(v);
select CAST('abc', 'Variant(String, UInt64)') as v, variantType(v);
select CAST('null', 'Variant(String, UInt64)') as v, variantType(v);
select CAST('[1, 2, 3]', 'Variant(String, Array(UInt64))') as v, variantType(v);
select CAST('[1, 2, 3', 'Variant(String, Array(UInt64))') as v, variantType(v);
select CAST('42', 'Variant(Date)') as v, variantType(v); -- {serverError INCORRECT_DATA}
select accurateCastOrNull('42', 'Variant(Date)') as v, variantType(v);

select CAST('42'::FixedString(2), 'Variant(String, UInt64)') as v, variantType(v);
select CAST('42'::LowCardinality(String), 'Variant(String, UInt64)') as v, variantType(v);
select CAST('42'::Nullable(String), 'Variant(String, UInt64)') as v, variantType(v);
select CAST(NULL::Nullable(String), 'Variant(String, UInt64)') as v, variantType(v);
select CAST('42'::LowCardinality(Nullable(String)), 'Variant(String, UInt64)') as v, variantType(v);
select CAST(NULL::LowCardinality(Nullable(String)), 'Variant(String, UInt64)') as v, variantType(v);
select CAST(NULL::LowCardinality(Nullable(FixedString(2))), 'Variant(String, UInt64)') as v, variantType(v);

set cast_string_to_variant_use_inference = 0;
select CAST('42'::LowCardinality(String), 'Variant(String, UInt64)') as v, variantType(v);
select CAST(materialize('42'::LowCardinality(String)), 'Variant(String, UInt64)') as v, variantType(v);
select CAST('42'::LowCardinality(Nullable(String)), 'Variant(String, UInt64)') as v, variantType(v);
select CAST(NULL::LowCardinality(Nullable(String)), 'Variant(String, UInt64)') as v, variantType(v);
select CAST(CAST(number % 2 ? NULL : '42', 'LowCardinality(Nullable(String))'), 'Variant(String, UInt64)') as v, variantType(v) from numbers(2);
select CAST('42'::LowCardinality(FixedString(2)), 'Variant(FixedString(2), UInt64)') as v, variantType(v);
select CAST('42'::LowCardinality(String), 'Variant(LowCardinality(String), UInt64)') as v, variantType(v);
select CAST([materialize('42'::LowCardinality(String))], 'Array(Variant(String, UInt64))') as v;
select accurateCastOrNull(materialize('42'::LowCardinality(String)), 'Variant(String, UInt64)') as v, variantType(v);
select CAST('42'::LowCardinality(String), 'Variant(Date, UInt64)'); -- {serverError CANNOT_CONVERT_TYPE}
select CAST(materialize(42::LowCardinality(UInt64)), 'Variant(String, UInt64)') as v, variantType(v) settings allow_suspicious_low_cardinality_types = 1;

