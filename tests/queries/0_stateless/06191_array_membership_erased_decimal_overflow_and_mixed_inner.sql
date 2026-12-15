-- An integer needle out of the range of a `Decimal` element held in a `Dynamic` is no match, as before,
-- rather than a `DECIMAL_OVERFLOW` from scaling it.
-- A `Dynamic` holding `Tuple(Dynamic)` whose field mixes alternatives between rows still gives the
-- right answers when the evaluation over the whole block is skipped.

SET allow_experimental_dynamic_type = 1;

SELECT has(materialize([toDecimal32('0.1', 9)::Dynamic]), toInt64(10000000000));
SELECT indexOf(materialize([toDecimal32('0.1', 9)::Dynamic]), toInt64(10000000000));
SELECT countEqual(materialize([toDecimal32('0.1', 9)::Dynamic]), toInt64(10000000000));
SELECT has(materialize([toDecimal32('0.1', 9)::Dynamic]), materialize(toInt64(10000000000)));

DROP TABLE IF EXISTS t_mixed_inner;
CREATE TABLE t_mixed_inner (n UInt64, a Array(Dynamic), d Dynamic) ENGINE = Memory;
INSERT INTO t_mixed_inner SELECT
    number,
    arrayMap(x -> tuple(if(number % 2, x::UInt64::Dynamic, x::Int64::Dynamic))::Dynamic, range(number % 10)),
    tuple(if(number % 2, (number % 7)::UInt64::Dynamic, (number % 7)::Int64::Dynamic))::Dynamic
FROM numbers(1000);

SELECT
    countIf(has(a, d) != (n % 7 < n % 10)),
    countIf(indexOf(a, d) != if(n % 7 < n % 10, n % 7 + 1, 0)),
    countIf(countEqual(a, d) != (n % 7 < n % 10))
FROM t_mixed_inner;

DROP TABLE t_mixed_inner;
