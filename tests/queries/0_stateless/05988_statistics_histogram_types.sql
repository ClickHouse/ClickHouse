-- `histogram(M)` statistics are accepted for the types whose values are represented by numbers and for `String` and
-- `FixedString`, also wrapped in `Nullable` and `LowCardinality`, and they take exactly one unsigned integer parameter. Estimates for `IPv4` and
-- `Decimal` columns are exact for few distinct values. The estimated rows of `t` are read from the plan of a join with a
-- one-row table.
-- Random settings limits: query_plan_optimize_join_order_limit=(10, None); use_statistics=(1, 1); materialize_statistics_on_insert=(1, 1); query_plan_optimize_join_order_randomize=(0, 0)
SET allow_statistics = 1, use_statistics = 1, materialize_statistics_on_insert = 1;
SET enable_analyzer = 1, enable_parallel_replicas = 0;
-- The parts are small, load their statistics anyway.
SET min_marks_per_part_to_load_statistics = 0;
SET allow_suspicious_low_cardinality_types = 1;

DROP TABLE IF EXISTS one;
DROP TABLE IF EXISTS types;
DROP TABLE IF EXISTS bad;
DROP TABLE IF EXISTS t;

SELECT 'Accepted types and parameters';
CREATE TABLE types
(
    id UInt64,
    c01 UInt8 STATISTICS(histogram(64)),
    c02 Int64 STATISTICS(histogram(64)),
    c03 UInt256 STATISTICS(histogram(64)),
    c04 Float32 STATISTICS(histogram(64)),
    c05 Float64 STATISTICS(histogram(64)),
    c06 Decimal(18, 4) STATISTICS(histogram(64)),
    c07 Decimal(76, 10) STATISTICS(histogram(64)),
    c08 Date STATISTICS(histogram(64)),
    c09 Date32 STATISTICS(histogram(64)),
    c10 DateTime STATISTICS(histogram(64)),
    c11 DateTime64(9) STATISTICS(histogram(64)),
    c12 Enum8('a' = 1, 'b' = 2) STATISTICS(histogram(64)),
    c13 Bool STATISTICS(histogram(64)),
    c14 IPv4 STATISTICS(histogram(64)),
    c15 Nullable(Int32) STATISTICS(histogram(64)),
    c16 LowCardinality(UInt32) STATISTICS(histogram(64)),
    c17 LowCardinality(Nullable(Float64)) STATISTICS(histogram(64)),
    c18 String STATISTICS(histogram(64)),
    c19 FixedString(4) STATISTICS(histogram(64)),
    c20 LowCardinality(String) STATISTICS(histogram(64)),
    c21 Nullable(String) STATISTICS(histogram(64)),
    c22 LowCardinality(Nullable(String)) STATISTICS(histogram(64)),
    smallest UInt32 STATISTICS(histogram(1)),
    largest UInt32 STATISTICS(histogram(768))
)
ENGINE = MergeTree
ORDER BY id
SETTINGS auto_statistics_types = '';
INSERT INTO types (id) SELECT number FROM numbers(10);
SELECT name, type, statistics FROM system.columns WHERE database = currentDatabase() AND table = 'types' ORDER BY position;
SELECT column, statistics FROM system.parts_columns WHERE database = currentDatabase() AND table = 'types' AND active ORDER BY column;

SELECT 'Rejected types';
CREATE TABLE bad (x UUID STATISTICS(histogram(64))) ENGINE = MergeTree ORDER BY tuple(); -- { serverError ILLEGAL_STATISTICS }
CREATE TABLE bad (x IPv6 STATISTICS(histogram(64))) ENGINE = MergeTree ORDER BY tuple(); -- { serverError ILLEGAL_STATISTICS }
CREATE TABLE bad (x Array(UInt32) STATISTICS(histogram(64))) ENGINE = MergeTree ORDER BY tuple(); -- { serverError ILLEGAL_STATISTICS }
CREATE TABLE bad (x Array(String) STATISTICS(histogram(64))) ENGINE = MergeTree ORDER BY tuple(); -- { serverError ILLEGAL_STATISTICS }
CREATE TABLE bad (x Map(String, String) STATISTICS(histogram(64))) ENGINE = MergeTree ORDER BY tuple(); -- { serverError ILLEGAL_STATISTICS }

SELECT 'Rejected parameters';
-- The other invalid parameters are checked by `05981_statistics_histogram_mcv`.
CREATE TABLE bad (x UInt32 STATISTICS(histogram(16.0))) ENGINE = MergeTree ORDER BY tuple(); -- { serverError BAD_ARGUMENTS }
CREATE TABLE bad (x UInt32 STATISTICS(histogram('16'))) ENGINE = MergeTree ORDER BY tuple(); -- { serverError BAD_ARGUMENTS }
CREATE TABLE bad (x UInt32 STATISTICS(histogram(-16))) ENGINE = MergeTree ORDER BY tuple(); -- { serverError BAD_ARGUMENTS }

CREATE TABLE one (k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS auto_statistics_types = '';
INSERT INTO one VALUES (1);

SELECT 'IPv4 and Decimal estimates';
CREATE TABLE t (id UInt64, k UInt64, a IPv4 STATISTICS(histogram(64)), d Decimal(18, 2) STATISTICS(histogram(64))) ENGINE = MergeTree ORDER BY id SETTINGS auto_statistics_types = '';
-- `a` is 0.0.0.1, 0.0.0.2 or 0.0.0.3, 10 rows each. `d` is 0, 1.5, ..., 13.5, 3 rows each.
INSERT INTO t SELECT number, 1, toIPv4(toUInt32(number % 3 + 1)), toDecimal64(number % 10 * 1.5, 2) FROM numbers(30);

SELECT 'a < toIPv4(\'0.0.0.3\')', estimate = actual, actual FROM (SELECT
    toUInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND a < toIPv4('0.0.0.3')) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE a < toIPv4('0.0.0.3')) AS actual);
SELECT 'a = toIPv4(\'0.0.0.2\')', estimate = actual, actual FROM (SELECT
    toUInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND a = toIPv4('0.0.0.2')) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE a = toIPv4('0.0.0.2')) AS actual);
SELECT 'a >= toIPv4(\'0.0.0.2\')', estimate = actual, actual FROM (SELECT
    toUInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND a >= toIPv4('0.0.0.2')) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE a >= toIPv4('0.0.0.2')) AS actual);
SELECT 'd < toDecimal64(4.5, 2)', estimate = actual, actual FROM (SELECT
    toUInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND d < toDecimal64(4.5, 2)) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE d < toDecimal64(4.5, 2)) AS actual);
SELECT 'd <= toDecimal64(4.5, 2)', estimate = actual, actual FROM (SELECT
    toUInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND d <= toDecimal64(4.5, 2)) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE d <= toDecimal64(4.5, 2)) AS actual);
SELECT 'd = toDecimal64(4.5, 2)', estimate = actual, actual FROM (SELECT
    toUInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND d = toDecimal64(4.5, 2)) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE d = toDecimal64(4.5, 2)) AS actual);
SELECT 'd > toDecimal64(12, 2)', estimate = actual, actual FROM (SELECT
    toUInt64OrNull((SELECT extract(explain, 't\\[(\\d+)\\]') FROM (EXPLAIN actions = 1, compact = 1, pretty = 1 SELECT count() FROM t, one WHERE t.k = one.k AND d > toDecimal64(12, 2)) WHERE explain LIKE '%⋈%' LIMIT 1)) AS estimate,
    (SELECT count() FROM t WHERE d > toDecimal64(12, 2)) AS actual);

DROP TABLE types;
DROP TABLE t;
DROP TABLE one;
