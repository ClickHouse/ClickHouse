SET input_format_values_deduce_templates_of_expressions = 0, input_format_null_as_default = 1;

DROP TABLE IF EXISTS t_values_null_dynamic;
CREATE TABLE t_values_null_dynamic
(
    x Tuple(a Dynamic, b UInt8),
    y Array(Tuple(c Dynamic, d UInt8)),
    z Map(String, Tuple(e Dynamic, f UInt8))
) ENGINE = Memory;

INSERT INTO t_values_null_dynamic VALUES (CAST((1, NULL), 'Tuple(a UInt8, b Nullable(Nothing))'), [CAST((2, NULL), 'Tuple(c UInt8, d Nullable(Nothing))')], map('k', CAST((toDate('2020-01-01'), NULL), 'Tuple(e Date, f Nullable(Nothing))')));
INSERT INTO t_values_null_dynamic VALUES ((toDate('2020-01-02'), NULL), [(toFloat32(1.5), NULL)], map('k', (toInt64(-1), NULL)));
INSERT INTO t_values_null_dynamic VALUES (CAST((3, 4), 'Tuple(a UInt8, b UInt8)'), [CAST((5, 6), 'Tuple(c UInt8, d UInt8)')], map('k', CAST(('s', 7), 'Tuple(e String, f UInt8)')));

SELECT x, dynamicType(x.a), y, dynamicType(y[1].c), z, dynamicType(z['k'].e) FROM t_values_null_dynamic ORDER BY x.b, toString(x.a);

DROP TABLE t_values_null_dynamic;

SET enable_nullable_tuple_type = 1;

DROP TABLE IF EXISTS t_values_null_dynamic_mixed;
CREATE TABLE t_values_null_dynamic_mixed
(
    x Array(Tuple(a Dynamic, b Decimal64(2))),
    y Array(Array(Tuple(c Dynamic, d UInt8))),
    z Tuple(e Dynamic, f UInt8)
) ENGINE = Memory;

INSERT INTO t_values_null_dynamic_mixed VALUES ([(1, NULL), (2, toDecimal64('1.230', 3))], [[], [(toUInt8(1), NULL)]], CAST((1, NULL), 'Nullable(Tuple(e UInt8, f Nullable(Nothing)))'));

SELECT arrayMap(t -> toFloat64(t.b), x), y, z FROM t_values_null_dynamic_mixed;

DROP TABLE t_values_null_dynamic_mixed;

DROP TABLE IF EXISTS t_values_null_dynamic_typed;
CREATE TABLE t_values_null_dynamic_typed (x Tuple(a Dynamic, b UInt8)) ENGINE = Memory;

INSERT INTO t_values_null_dynamic_typed VALUES ((toUInt8(1), CAST(NULL, 'Nullable(String)')));

SELECT x, dynamicType(x.a) FROM t_values_null_dynamic_typed;

DROP TABLE t_values_null_dynamic_typed;

DROP TABLE IF EXISTS t_values_null_dynamic_nested_typed;
CREATE TABLE t_values_null_dynamic_nested_typed
(
    x Array(Tuple(a Dynamic, b UInt8)),
    y Map(String, Tuple(c Dynamic, d UInt8)),
    z Tuple(e Dynamic, f UInt8),
    w Tuple(g Dynamic, h UInt8)
) ENGINE = Memory;

INSERT INTO t_values_null_dynamic_nested_typed VALUES ([(toUInt8(1), CAST(NULL, 'Nullable(String)')), (toUInt8(2), '5')], map('k', (toUInt8(1), CAST(NULL, 'Nullable(String)'))), (toUInt8(1), CAST(NULL, 'LowCardinality(Nullable(String))')), (toUInt8(1), CAST(NULL, 'Variant(String)')));

SELECT x, dynamicType(x[1].a), y, dynamicType(y['k'].c), z, dynamicType(z.e), w, dynamicType(w.g) FROM t_values_null_dynamic_nested_typed;

DROP TABLE t_values_null_dynamic_nested_typed;

DROP TABLE IF EXISTS t_values_null_dynamic_in_dynamic;
CREATE TABLE t_values_null_dynamic_in_dynamic
(
    x Tuple(a Dynamic, b UInt8),
    y Array(Tuple(c Dynamic, d UInt8)),
    z Map(String, Tuple(e Dynamic, f UInt8))
) ENGINE = Memory;

INSERT INTO t_values_null_dynamic_in_dynamic VALUES (CAST((toUInt8(1), NULL), 'Dynamic'), CAST([(toUInt8(1), NULL)], 'Dynamic'), CAST(map('k', (toUInt8(1), NULL)), 'Dynamic'));

SELECT x, y, z FROM t_values_null_dynamic_in_dynamic;

DROP TABLE t_values_null_dynamic_in_dynamic;

DROP TABLE IF EXISTS t_values_null_dynamic_variant_date;
CREATE TABLE t_values_null_dynamic_variant_date (x Array(Tuple(a Dynamic, b DateTime('UTC')))) ENGINE = Memory;

-- A NULL in a `Variant` source does not change the other values of the same source type.
INSERT INTO t_values_null_dynamic_variant_date VALUES ([(toUInt8(1), CAST(NULL, 'Variant(Date)')), (toUInt8(2), CAST(toDate('2020-01-01'), 'Variant(Date)'))]);

SELECT x FROM t_values_null_dynamic_variant_date;

DROP TABLE t_values_null_dynamic_variant_date;
