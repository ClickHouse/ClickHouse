-- Tags: no-fasttest
-- no-fasttest: Substrait is not built in fast test

SET enable_substrait = 1;

DROP TABLE IF EXISTS t_substrait_decimal_digits;
CREATE TABLE t_substrait_decimal_digits (k Int64) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_substrait_decimal_digits VALUES (1);

-- Decimal arithmetic can leave more digits in a value than its type declares. A Substrait decimal cannot hold such a value.
SELECT toDecimal32(999999999, 0) + toDecimal32(999999999, 0) AS d, toTypeName(d) FROM t_substrait_decimal_digits;
EXPLAIN SUBSTRAIT SELECT toDecimal32(999999999, 0) + toDecimal32(999999999, 0) AS d FROM t_substrait_decimal_digits; -- { serverError NOT_IMPLEMENTED }
EXPLAIN SUBSTRAIT SELECT toDecimal32(-999999999, 0) - toDecimal32(999999999, 0) AS d FROM t_substrait_decimal_digits; -- { serverError NOT_IMPLEMENTED }
EXPLAIN SUBSTRAIT SELECT toDecimal64('9999999999999999.99', 2) + toDecimal64('0.01', 2) AS d FROM t_substrait_decimal_digits; -- { serverError NOT_IMPLEMENTED }

-- The largest values that fit.
SELECT count() FROM (EXPLAIN SUBSTRAIT SELECT toDecimal32(999999999, 0) AS d FROM t_substrait_decimal_digits);
SELECT count() FROM (EXPLAIN SUBSTRAIT SELECT toDecimal32(-999999999, 0) AS d FROM t_substrait_decimal_digits);

DROP TABLE t_substrait_decimal_digits;
