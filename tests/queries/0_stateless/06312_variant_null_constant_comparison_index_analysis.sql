-- A comparison with a NULL `Variant` constant under `use_variant_default_implementation_for_comparisons = 0`
-- compares NULL as a value: index analysis must not treat it as always false.
SET use_variant_default_implementation_for_comparisons = 0;

DROP TABLE IF EXISTS t_variant_null;
CREATE TABLE t_variant_null (k UInt64, p UInt8, v Variant(DateTime('UTC'), String))
ENGINE = MergeTree PARTITION BY p ORDER BY k SETTINGS index_granularity = 1;
INSERT INTO t_variant_null VALUES (1, 1, toDateTime(1675195200, 'UTC')), (2, 2, 'x'), (3, 3, NULL);

SELECT count() FROM t_variant_null WHERE v = CAST(NULL, 'Variant(DateTime(''UTC''), String)');
SELECT count() FROM t_variant_null WHERE v != CAST(NULL, 'Variant(DateTime(''UTC''), String)');
SELECT count() FROM t_variant_null WHERE v < CAST(NULL, 'Variant(DateTime(''UTC''), String)');
SELECT count() FROM t_variant_null WHERE v <= CAST(NULL, 'Variant(DateTime(''UTC''), String)');
SELECT count() FROM t_variant_null WHERE v > CAST(NULL, 'Variant(DateTime(''UTC''), String)');
SELECT count() FROM t_variant_null WHERE v >= CAST(NULL, 'Variant(DateTime(''UTC''), String)');
SELECT count() FROM t_variant_null WHERE CAST(NULL, 'Variant(DateTime(''UTC''), String)') > v;
SELECT count() FROM t_variant_null WHERE NOT (v = CAST(NULL, 'Variant(DateTime(''UTC''), String)'));
SELECT count() FROM t_variant_null WHERE (v, 1) != (CAST(NULL, 'Variant(DateTime(''UTC''), String)'), 1);
SELECT count() FROM t_variant_null WHERE k = 1 OR v = CAST(NULL, 'Variant(DateTime(''UTC''), String)');
SELECT count() FROM t_variant_null WHERE p = 1 OR v = CAST(NULL, 'Variant(DateTime(''UTC''), String)');
SELECT k FROM t_variant_null WHERE v != CAST(NULL, 'Variant(DateTime(''UTC''), String)') ORDER BY k;

SET use_variant_default_implementation_for_comparisons = 1;
SELECT count() FROM t_variant_null WHERE v != CAST(NULL, 'Variant(DateTime(''UTC''), String)');

DROP TABLE t_variant_null;
