-- An explicit state version 0 of an `AggregateFunction` inside a `SimpleAggregateFunction` survives the version pin of
-- `CREATE TABLE`, `ALTER TABLE ... ADD COLUMN` and `CREATE TABLE ... AS SELECT`: parts written before a reload are read back.

SET flatten_nested = 0;
SET allow_suspicious_variant_types = 1;
SET allow_suspicious_aggregate_function_version_0 = 0;

DROP VIEW IF EXISTS saf_v0_view;
DROP TABLE IF EXISTS saf_v0;
DROP TABLE IF EXISTS saf_v0_ctas;
DROP TABLE IF EXISTS saf_v0_variant;
DROP TABLE IF EXISTS saf_v0_suspicious;
DROP TABLE IF EXISTS saf_v0_unvalidated;
DROP TABLE IF EXISTS saf_v0_stripe_log;

CREATE TABLE saf_v0
(
    k UInt8,
    p0 AggregateFunction(0, quantileDeterministic, UInt64, UInt64),
    s0 SimpleAggregateFunction(anyLast, AggregateFunction(0, quantileDeterministic, UInt64, UInt64)),
    sv SimpleAggregateFunction(anyLast, AggregateFunction(quantileDeterministic, UInt64, UInt64)),
    t0 SimpleAggregateFunction(anyLast, Tuple(AggregateFunction(0, quantileDeterministic, UInt64, UInt64), AggregateFunction(quantileDeterministic, UInt64, UInt64))),
    a0 Array(SimpleAggregateFunction(anyLast, AggregateFunction(0, quantileDeterministic, UInt64, UInt64))),
    n0 Nested(s SimpleAggregateFunction(anyLast, AggregateFunction(0, quantileDeterministic, UInt64, UInt64))),
    q0 AggregateFunction(0, uniq, UInt64),
    u0 SimpleAggregateFunction(any, AggregateFunction(0, uniq, UInt64)),
    ns0 SimpleAggregateFunction(anyLast, SimpleAggregateFunction(anyLast, AggregateFunction(0, quantileDeterministic, UInt64, UInt64)))
)
ENGINE = MergeTree ORDER BY k;

ALTER TABLE saf_v0 ADD COLUMN c0 SimpleAggregateFunction(anyLast, AggregateFunction(0, quantileDeterministic, UInt64, UInt64));

-- A state version 0 that the type name cannot keep is refused also inside the value type, unless allow_suspicious_aggregate_function_version_0 = 1.
CREATE TABLE saf_v0_refused (s SimpleAggregateFunction(any, AggregateFunction(0, uniq, AggregateFunction(0, sumMap, Array(UInt8), Array(UInt8))))) ENGINE = Memory; -- { serverError BAD_ARGUMENTS }
ALTER TABLE saf_v0 ADD COLUMN r0 SimpleAggregateFunction(anyLast, AggregateFunction(0, sumMap, Array(UInt8), Array(UInt8))); -- { serverError BAD_ARGUMENTS }
DESCRIBE format(JSONEachRow, 's SimpleAggregateFunction(anyLast, AggregateFunction(0, sumMap, Array(UInt8), Array(UInt8)))', '{}'); -- { serverError BAD_ARGUMENTS }

INSERT INTO saf_v0 SELECT
    number % 3,
    quantileDeterministicState(number, number),
    quantileDeterministicState(number, number),
    quantileDeterministicState(number, number),
    (quantileDeterministicState(number, number), quantileDeterministicState(number, number)),
    [quantileDeterministicState(number, number)],
    [tuple(quantileDeterministicState(number, number))],
    uniqState(number),
    uniqState(number),
    quantileDeterministicState(number, number),
    quantileDeterministicState(number, number)
FROM numbers(30) GROUP BY number % 3;

CREATE TABLE saf_v0_ctas ENGINE = MergeTree ORDER BY k AS
SELECT number % 3 AS k, CAST(quantileDeterministicState(number, number), 'SimpleAggregateFunction(anyLast, AggregateFunction(0, quantileDeterministic, UInt64, UInt64))') AS s0
FROM numbers(30) GROUP BY k;

CREATE TABLE saf_v0_variant
(
    k UInt8,
    v SimpleAggregateFunction(anyLast, Variant(AggregateFunction(0, quantileDeterministic, UInt64, UInt64), AggregateFunction(1, quantileDeterministic, UInt64, UInt64)))
)
ENGINE = MergeTree ORDER BY k;
INSERT INTO saf_v0_variant SELECT 0, CAST(quantileDeterministicState(number, number), 'AggregateFunction(0, quantileDeterministic, UInt64, UInt64)') FROM numbers(30);
INSERT INTO saf_v0_variant SELECT 1, CAST(quantileDeterministicState(number, number), 'AggregateFunction(1, quantileDeterministic, UInt64, UInt64)') FROM numbers(30);

-- `StripeLog` reads a column by the type name in the header of its file, so a version lost there is a wrong result before any reload.
CREATE TABLE saf_v0_stripe_log (u0 SimpleAggregateFunction(anyLast, AggregateFunction(0, uniq, UInt64))) ENGINE = StripeLog;
INSERT INTO saf_v0_stripe_log SELECT uniqState(number) FROM numbers(10);
SELECT finalizeAggregation(u0) FROM saf_v0_stripe_log;

-- Where such a type is accepted, it is pinned like any other.
SET allow_suspicious_aggregate_function_version_0 = 1;
CREATE TABLE saf_v0_suspicious (k UInt8, m0 SimpleAggregateFunction(anyLast, AggregateFunction(0, sumMap, Array(UInt8), Array(Decimal32(2)))), x0 SimpleAggregateFunction(anyLast, Tuple(AggregateFunction(0, quantileDeterministic, UInt64, UInt64), AggregateFunction(0, sumMap, Array(UInt8), Array(Decimal32(2)))))) ENGINE = MergeTree ORDER BY k;
ALTER TABLE saf_v0_suspicious ADD COLUMN c1 SimpleAggregateFunction(anyLast, Tuple(AggregateFunction(0, quantileDeterministic, UInt64, UInt64), AggregateFunction(0, sumMap, Array(UInt8), Array(Decimal32(2)))));
INSERT INTO saf_v0_suspicious SELECT number % 3, sumMapState([toUInt8(number % 2)], [toDecimal32(number, 2)]),
    (quantileDeterministicState(number, number), sumMapState([toUInt8(number % 2)], [toDecimal32(number, 2)])),
    (quantileDeterministicState(number, number), sumMapState([toUInt8(number % 2)], [toDecimal32(number, 2)])) FROM numbers(30) GROUP BY number % 3;
SET allow_suspicious_aggregate_function_version_0 = 0;
SET validate_experimental_and_suspicious_types_inside_nested_types = 0;
CREATE TABLE saf_v0_unvalidated (k UInt8, x0 SimpleAggregateFunction(anyLast, Tuple(AggregateFunction(0, quantileDeterministic, UInt64, UInt64), AggregateFunction(0, sumMap, Array(UInt8), Array(Decimal32(2)))))) ENGINE = MergeTree ORDER BY k;
INSERT INTO saf_v0_unvalidated SELECT number % 3, (quantileDeterministicState(number, number), sumMapState([toUInt8(number % 2)], [toDecimal32(number, 2)])) FROM numbers(30) GROUP BY number % 3;
SET validate_experimental_and_suspicious_types_inside_nested_types = 1;
CREATE VIEW saf_v0_view (k UInt8, x0 SimpleAggregateFunction(anyLast, Tuple(AggregateFunction(0, quantileDeterministic, UInt64, UInt64), AggregateFunction(0, sumMap, Array(UInt8), Array(Decimal32(2)))))) AS SELECT k, x0 FROM saf_v0_suspicious;

SELECT table, name, type FROM system.columns
WHERE database = currentDatabase() AND table IN ('saf_v0', 'saf_v0_ctas', 'saf_v0_variant', 'saf_v0_suspicious', 'saf_v0_unvalidated', 'saf_v0_view') AND name != 'k' ORDER BY table, position;
-- An explicit 0 keeps the layout of the plain `AggregateFunction(0, ...)` column; the unversioned spelling gets the current version.
SELECT k, hex(s0) = hex(p0), hex(sv) != hex(p0), hex(t0.1) = hex(p0), hex(t0.2) = hex(sv), hex(a0[1]) = hex(p0),
    hex((n0[1]).s) = hex(p0), hex(c0) = hex(p0), hex(u0) = hex(q0), hex(ns0) = hex(p0)
FROM saf_v0 ORDER BY k SETTINGS enable_parallel_replicas = 0;

DETACH TABLE saf_v0;
ATTACH TABLE saf_v0;
DETACH TABLE saf_v0_ctas;
ATTACH TABLE saf_v0_ctas;
DETACH TABLE saf_v0_variant;
ATTACH TABLE saf_v0_variant;
DETACH TABLE saf_v0_view;
DETACH TABLE saf_v0_suspicious;
ATTACH TABLE saf_v0_suspicious;
ATTACH TABLE saf_v0_view;
DETACH TABLE saf_v0_unvalidated;
ATTACH TABLE saf_v0_unvalidated;

SELECT table, name, type FROM system.columns
WHERE database = currentDatabase() AND table IN ('saf_v0', 'saf_v0_ctas', 'saf_v0_variant', 'saf_v0_suspicious', 'saf_v0_unvalidated', 'saf_v0_view') AND name != 'k' ORDER BY table, position;
SELECT k, finalizeAggregation(s0), finalizeAggregation(sv), finalizeAggregation(t0.1), finalizeAggregation(t0.2), finalizeAggregation(a0[1]),
    finalizeAggregation((n0[1]).s), finalizeAggregation(c0), finalizeAggregation(u0), finalizeAggregation(ns0)
FROM saf_v0 ORDER BY k;
SELECT k, finalizeAggregation(s0) FROM saf_v0_ctas ORDER BY k;
SELECT k, variantType(v), finalizeAggregation(variantElement(v, 'AggregateFunction(quantileDeterministic, UInt64, UInt64)')) FROM saf_v0_variant WHERE k = 0;
SELECT k, variantType(v), finalizeAggregation(variantElement(v, 'AggregateFunction(1, quantileDeterministic, UInt64, UInt64)')) FROM saf_v0_variant WHERE k = 1;
SELECT k, finalizeAggregation(m0), finalizeAggregation(x0.1), finalizeAggregation(x0.2), finalizeAggregation(c1.1), finalizeAggregation(c1.2) FROM saf_v0_suspicious ORDER BY k;
SELECT k, finalizeAggregation(x0.1), finalizeAggregation(x0.2) FROM saf_v0_unvalidated ORDER BY k;
SELECT k, finalizeAggregation(x0.1), finalizeAggregation(x0.2) FROM saf_v0_view ORDER BY k;
SELECT k, hex(s0) = hex(p0), hex(sv) != hex(p0), hex(t0.1) = hex(p0), hex(t0.2) = hex(sv), hex(a0[1]) = hex(p0),
    hex((n0[1]).s) = hex(p0), hex(c0) = hex(p0), hex(u0) = hex(q0), hex(ns0) = hex(p0)
FROM saf_v0 ORDER BY k SETTINGS enable_parallel_replicas = 0;

DROP VIEW saf_v0_view;
DROP TABLE saf_v0;
DROP TABLE saf_v0_ctas;
DROP TABLE saf_v0_variant;
DROP TABLE saf_v0_suspicious;
DROP TABLE saf_v0_unvalidated;
DROP TABLE saf_v0_stripe_log;
