-- A non-NULL `Nullable(Tuple(Dynamic))` constant converted to a `Variant` that has a compatible `Tuple` alternative:
-- `Variant` cannot be inside `Nullable`, so the conversion must not wrap it into one.

SELECT x, variantType(x) FROM values('x Variant(String, Tuple(UInt8))', toNullable(tuple(CAST(toUInt8(5), 'Dynamic'))));
SELECT x, arrayMap(v -> variantType(v), x) FROM values('x Array(Variant(String, Tuple(UInt8)))', [toNullable(tuple(CAST(toUInt8(5), 'Dynamic')))]);
SELECT x, variantType(x) FROM values('x Variant(String, Tuple(UInt8))', CAST(NULL, 'Nullable(Tuple(Dynamic))'));

SELECT (1, CAST(tuple(toUInt8(5)), 'Variant(String, Tuple(UInt8))')) IN ((1, toNullable(tuple(CAST(toUInt8(5), 'Dynamic')))));
SELECT (1, CAST(tuple(toUInt8(6)), 'Variant(String, Tuple(UInt8))')) IN ((1, toNullable(tuple(CAST(toUInt8(5), 'Dynamic')))));

DROP TABLE IF EXISTS t_nullable_tuple_dynamic_to_variant;
CREATE TABLE t_nullable_tuple_dynamic_to_variant (x Variant(String, Tuple(UInt8))) ENGINE = Memory;
INSERT INTO t_nullable_tuple_dynamic_to_variant SETTINGS input_format_values_deduce_templates_of_expressions = 0
    VALUES (toNullable(tuple(CAST(toUInt8(5), 'Dynamic'))));
SELECT x, variantType(x) FROM t_nullable_tuple_dynamic_to_variant;
DROP TABLE t_nullable_tuple_dynamic_to_variant;
