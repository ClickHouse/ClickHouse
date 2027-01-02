-- An integer constant must not be stored in the `Bool` alternative of a `Variant` that also has an
-- integer alternative: `IN` must match the same integer rows as `=`, and the `Values` expression
-- fallback must store the value in the integer alternative.
SET enable_variant_type = 1;

DROP TABLE IF EXISTS t_variant_bool_in;
CREATE TABLE t_variant_bool_in (id UInt8, v Variant(Bool, UInt32)) ENGINE = Memory;
INSERT INTO t_variant_bool_in VALUES (1, 2), (2, true), (3, 300);
SELECT 'eq', id FROM t_variant_bool_in WHERE v = 2 ORDER BY id;
SELECT 'in', id FROM t_variant_bool_in WHERE v IN (2) ORDER BY id;
SELECT 'in_uint32', id FROM t_variant_bool_in WHERE v IN (toUInt32(2)) ORDER BY id;
SELECT 'in_300', id FROM t_variant_bool_in WHERE v IN (300) ORDER BY id;
SELECT 'in_true', id FROM t_variant_bool_in WHERE v IN (true) ORDER BY id;
SELECT 'not_in', id FROM t_variant_bool_in WHERE v NOT IN (2) ORDER BY id;
DROP TABLE t_variant_bool_in;

DROP TABLE IF EXISTS t_variant_bool_in_mt;
CREATE TABLE t_variant_bool_in_mt (id UInt8, v Variant(Bool, UInt32)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_variant_bool_in_mt VALUES (1, 2), (2, true), (3, 300);
SELECT 'mt_where', id FROM t_variant_bool_in_mt WHERE v IN (2) ORDER BY id;
SELECT 'mt_prewhere', id FROM t_variant_bool_in_mt PREWHERE v IN (2) ORDER BY id;
DROP TABLE t_variant_bool_in_mt;

SELECT 'nested', [2::UInt32::Variant(Bool, UInt32)] IN ([2]);

SELECT v, variantType(v) FROM format(Values, 'v Variant(Bool, UInt32)', '(1+1)');
SELECT v, variantType(v) FROM format(Values, 'v Variant(Bool, String)', '(2+3)');

-- A wrapped `Bool` source keeps the `Bool` alternative. Expression templates are disabled so that the
-- single-expression `Field` conversion is used.
SELECT v, variantType(v) FROM format(Values, 'v Variant(Bool, UInt32)', '(toNullable(true))') SETTINGS input_format_values_deduce_templates_of_expressions = 0;
SELECT v, variantType(v) FROM format(Values, 'v Variant(Bool, UInt32)', '(toLowCardinality(true))') SETTINGS input_format_values_deduce_templates_of_expressions = 0;
SELECT v, variantType(v) FROM format(Values, 'v Variant(Bool, UInt32)', '(toNullable(1+1))') SETTINGS input_format_values_deduce_templates_of_expressions = 0;

-- A JSON-like `Variant`: an integer constant goes to the integer alternative, not to `Float64`.
DROP TABLE IF EXISTS t_variant_bool_in_json;
CREATE TABLE t_variant_bool_in_json (id UInt8, v Variant(Bool, Float64, Int64, String)) ENGINE = Memory;
INSERT INTO t_variant_bool_in_json VALUES (1, 5), (2, true), (3, 2.5), (4, 'x');
SELECT 'json_in', id FROM t_variant_bool_in_json WHERE v IN (5) ORDER BY id;
SELECT 'json_in_true', id FROM t_variant_bool_in_json WHERE v IN (true) ORDER BY id;
SELECT 'json_in_float', id FROM t_variant_bool_in_json WHERE v IN (2.5) ORDER BY id;
DROP TABLE t_variant_bool_in_json;

-- Wide integers are converted to the integer alternative, not to `Bool`.
DROP TABLE IF EXISTS t_variant_bool_in_wide;
CREATE TABLE t_variant_bool_in_wide (id UInt8, v Variant(Bool, Int64)) ENGINE = Memory;
INSERT INTO t_variant_bool_in_wide VALUES (1, 2), (2, true);
SELECT 'wide_uint128', id FROM t_variant_bool_in_wide WHERE v IN (toUInt128(2)) ORDER BY id;
SELECT 'wide_int256', id FROM t_variant_bool_in_wide WHERE v IN (toInt256(2)) ORDER BY id;
DROP TABLE t_variant_bool_in_wide;
SELECT v, variantType(v) FROM format(Values, 'v Variant(Bool, Int64)', '(toUInt128(2))') SETTINGS input_format_values_deduce_templates_of_expressions = 0;

-- A `LowCardinality(Bool)` alternative does not take an integer when an integer alternative exists.
SET allow_suspicious_variant_types = 1;
SET allow_suspicious_low_cardinality_types = 1;
SELECT v, variantType(v), toUInt8(variantElement(v, 'LowCardinality(Bool)')) FROM format(Values, 'v Variant(LowCardinality(Bool), UInt32)', '(1+1)');
SELECT v, variantType(v) FROM format(Values, 'v Variant(LowCardinality(Bool), UInt32)', '(true)');
SELECT v, variantType(v) FROM format(Values, 'v Variant(LowCardinality(Bool), UInt32)', '(toNullable(true))');

-- `SimpleAggregateFunction(any, Bool)` is stored like `Bool`.
SELECT v, variantType(v) FROM format(Values, 'v Variant(Int64, SimpleAggregateFunction(any, Bool))', '(1+1)') SETTINGS input_format_values_deduce_templates_of_expressions = 0;
SELECT v, variantType(v) FROM format(Values, 'v Variant(Bool, UInt32)', '(CAST(true, \'SimpleAggregateFunction(any, Bool)\'))') SETTINGS input_format_values_deduce_templates_of_expressions = 0;

-- A `Bool` value read back as an untagged integer by an aggregate function that keeps a `Field` stays `Bool`.
SELECT toString(any(v) RESPECT NULLS), variantType(any(v) RESPECT NULLS), toString(groupArrayInsertAt(v, toUInt8(0))), toString(groupArraySorted(1)(v)) FROM (SELECT true::Variant(Bool, UInt32) AS v);
SELECT toString(any(v) RESPECT NULLS), variantType(any(v) RESPECT NULLS), toString(groupArraySorted(1)(v)) FROM (SELECT 7::UInt32::Variant(Bool, UInt32) AS v);

-- 0 and 1 of a non-integer or wide source are converted to `Bool` when there is no integer alternative.
SELECT 'bool_uint128', true::Variant(Bool, String) IN (toUInt128(1));
SELECT 'bool_float', true::Variant(Bool, String) IN (1.0);
SELECT v, variantType(v) FROM format(Values, 'v Variant(Bool, String)', '(toUInt128(1))') SETTINGS input_format_values_deduce_templates_of_expressions = 0;

-- `UInt512` and `Int512` go to the integer alternative.
DROP TABLE IF EXISTS t_variant_bool_in_512;
CREATE TABLE t_variant_bool_in_512 (id UInt8, v Variant(Bool, Float64, Int64, String)) ENGINE = Memory;
INSERT INTO t_variant_bool_in_512 VALUES (1, 5), (2, true);
SELECT 'uint512', id FROM t_variant_bool_in_512 WHERE v IN (toUInt512(5)) ORDER BY id;
SELECT 'int512', id FROM t_variant_bool_in_512 WHERE v IN (toInt512(5)) ORDER BY id;
DROP TABLE t_variant_bool_in_512;

-- A `DateTime` is not treated as an integer.
SELECT v, variantType(v) FROM format(Values, 'v Variant(Date32, Int64)', '(toDateTime(300, \'UTC\'))') SETTINGS input_format_values_deduce_templates_of_expressions = 0;
