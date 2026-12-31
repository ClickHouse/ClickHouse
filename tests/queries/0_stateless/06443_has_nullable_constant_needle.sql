-- A constant `Nullable` needle that is not NULL must be compared as the same constant without `Nullable`,
-- so that `has` agrees with the skip indexes, which look up the constant without `Nullable`.

DROP TABLE IF EXISTS t_has_nullable_needle;

CREATE TABLE t_has_nullable_needle
(
    id UInt32,
    bf Array(String),
    ng Array(String),
    tx Array(String),
    m Map(LowCardinality(String), UInt8),
    INDEX i_bf bf TYPE bloom_filter GRANULARITY 1,
    INDEX i_ng ng TYPE ngrambf_v1(2, 256, 2, 0) GRANULARITY 1,
    INDEX i_tx tx TYPE text(tokenizer = 'array') GRANULARITY 1,
    INDEX i_m mapKeys(m) TYPE bloom_filter GRANULARITY 1
)
ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;

INSERT INTO t_has_nullable_needle VALUES
    (0, ['K1'], ['K1'], ['K1'], {'K1' : 1}),
    (1, ['K1\0'], ['K1\0'], ['K1\0'], {'K1\0' : 1}),
    (2, ['X'], ['X'], ['X'], {'X' : 1});

-- { echoOn }

-- Every cell is the row with the padded value: `bf`, `ng`, `tx`, `m`, with the skip indexes and without them.
SET use_skip_indexes = 1;

-- The indexes are used: each query leaves a single granule of the three. There are three forms of `has` per column, and `indexOf` over `bf`.
SELECT
    (SELECT count() FROM (EXPLAIN indexes = 1
        SELECT id FROM t_has_nullable_needle WHERE has(bf, toNullable(toFixedString('K1', 3)))
        UNION ALL SELECT id FROM t_has_nullable_needle WHERE has(bf, toLowCardinality(toNullable(toFixedString('K1', 3))))
        UNION ALL SELECT id FROM t_has_nullable_needle WHERE has(bf, (SELECT toFixedString('K1', 3)))
        UNION ALL SELECT id FROM t_has_nullable_needle WHERE indexOf(bf, toNullable(toFixedString('K1', 3))) > 0)
    WHERE explain ILIKE '%Granules: 1/3%'),
    (SELECT count() FROM (EXPLAIN indexes = 1
        SELECT id FROM t_has_nullable_needle WHERE has(ng, toNullable(toFixedString('K1', 3)))
        UNION ALL SELECT id FROM t_has_nullable_needle WHERE has(ng, toLowCardinality(toNullable(toFixedString('K1', 3))))
        UNION ALL SELECT id FROM t_has_nullable_needle WHERE has(ng, (SELECT toFixedString('K1', 3))))
    WHERE explain ILIKE '%Granules: 1/3%'),
    (SELECT count() FROM (EXPLAIN indexes = 1
        SELECT id FROM t_has_nullable_needle WHERE has(tx, toNullable(toFixedString('K1', 3)))
        UNION ALL SELECT id FROM t_has_nullable_needle WHERE has(tx, toLowCardinality(toNullable(toFixedString('K1', 3))))
        UNION ALL SELECT id FROM t_has_nullable_needle WHERE has(tx, (SELECT toFixedString('K1', 3))))
    WHERE explain ILIKE '%Granules: 1/3%'),
    (SELECT count() FROM (EXPLAIN indexes = 1
        SELECT id FROM t_has_nullable_needle WHERE has(m, toNullable(toFixedString('K1', 3)))
        UNION ALL SELECT id FROM t_has_nullable_needle WHERE has(m, toLowCardinality(toNullable(toFixedString('K1', 3))))
        UNION ALL SELECT id FROM t_has_nullable_needle WHERE has(m, (SELECT toFixedString('K1', 3))))
    WHERE explain ILIKE '%Granules: 1/3%')
SETTINGS enable_parallel_replicas = 0; -- With parallel replicas the plan can show no indexes.

SELECT
    (SELECT groupArray(id) FROM t_has_nullable_needle WHERE has(bf, toFixedString('K1', 3))),
    (SELECT groupArray(id) FROM t_has_nullable_needle WHERE has(ng, toFixedString('K1', 3))),
    (SELECT groupArray(id) FROM t_has_nullable_needle WHERE has(tx, toFixedString('K1', 3))),
    (SELECT groupArray(id) FROM t_has_nullable_needle WHERE has(m, toFixedString('K1', 3)));

SELECT
    (SELECT groupArray(id) FROM t_has_nullable_needle WHERE has(bf, toNullable(toFixedString('K1', 3)))),
    (SELECT groupArray(id) FROM t_has_nullable_needle WHERE has(ng, toNullable(toFixedString('K1', 3)))),
    (SELECT groupArray(id) FROM t_has_nullable_needle WHERE has(tx, toNullable(toFixedString('K1', 3)))),
    (SELECT groupArray(id) FROM t_has_nullable_needle WHERE has(m, toNullable(toFixedString('K1', 3))));

SELECT
    (SELECT groupArray(id) FROM t_has_nullable_needle WHERE has(bf, toLowCardinality(toNullable(toFixedString('K1', 3))))),
    (SELECT groupArray(id) FROM t_has_nullable_needle WHERE has(ng, toLowCardinality(toNullable(toFixedString('K1', 3))))),
    (SELECT groupArray(id) FROM t_has_nullable_needle WHERE has(tx, toLowCardinality(toNullable(toFixedString('K1', 3))))),
    (SELECT groupArray(id) FROM t_has_nullable_needle WHERE has(m, toLowCardinality(toNullable(toFixedString('K1', 3)))));

-- A scalar subquery returns a `Nullable` constant.
SELECT
    (SELECT groupArray(id) FROM t_has_nullable_needle WHERE has(bf, (SELECT toFixedString('K1', 3)))),
    (SELECT groupArray(id) FROM t_has_nullable_needle WHERE has(ng, (SELECT toFixedString('K1', 3)))),
    (SELECT groupArray(id) FROM t_has_nullable_needle WHERE has(tx, (SELECT toFixedString('K1', 3)))),
    (SELECT groupArray(id) FROM t_has_nullable_needle WHERE has(m, (SELECT toFixedString('K1', 3))));

SELECT groupArray(id) FROM t_has_nullable_needle WHERE indexOf(bf, toNullable(toFixedString('K1', 3))) > 0;

SET use_skip_indexes = 0;

SELECT
    (SELECT groupArray(id) FROM t_has_nullable_needle WHERE has(bf, toFixedString('K1', 3))),
    (SELECT groupArray(id) FROM t_has_nullable_needle WHERE has(ng, toFixedString('K1', 3))),
    (SELECT groupArray(id) FROM t_has_nullable_needle WHERE has(tx, toFixedString('K1', 3))),
    (SELECT groupArray(id) FROM t_has_nullable_needle WHERE has(m, toFixedString('K1', 3)));

SELECT
    (SELECT groupArray(id) FROM t_has_nullable_needle WHERE has(bf, toNullable(toFixedString('K1', 3)))),
    (SELECT groupArray(id) FROM t_has_nullable_needle WHERE has(ng, toNullable(toFixedString('K1', 3)))),
    (SELECT groupArray(id) FROM t_has_nullable_needle WHERE has(tx, toNullable(toFixedString('K1', 3)))),
    (SELECT groupArray(id) FROM t_has_nullable_needle WHERE has(m, toNullable(toFixedString('K1', 3))));

SELECT
    (SELECT groupArray(id) FROM t_has_nullable_needle WHERE has(bf, toLowCardinality(toNullable(toFixedString('K1', 3))))),
    (SELECT groupArray(id) FROM t_has_nullable_needle WHERE has(ng, toLowCardinality(toNullable(toFixedString('K1', 3))))),
    (SELECT groupArray(id) FROM t_has_nullable_needle WHERE has(tx, toLowCardinality(toNullable(toFixedString('K1', 3))))),
    (SELECT groupArray(id) FROM t_has_nullable_needle WHERE has(m, toLowCardinality(toNullable(toFixedString('K1', 3)))));

SELECT
    (SELECT groupArray(id) FROM t_has_nullable_needle WHERE has(bf, (SELECT toFixedString('K1', 3)))),
    (SELECT groupArray(id) FROM t_has_nullable_needle WHERE has(ng, (SELECT toFixedString('K1', 3)))),
    (SELECT groupArray(id) FROM t_has_nullable_needle WHERE has(tx, (SELECT toFixedString('K1', 3)))),
    (SELECT groupArray(id) FROM t_has_nullable_needle WHERE has(m, (SELECT toFixedString('K1', 3))));

SELECT groupArray(id) FROM t_has_nullable_needle WHERE indexOf(bf, toNullable(toFixedString('K1', 3))) > 0;

-- The other functions, with a plain and a `Nullable` constant.
SELECT
    indexOf(materialize(['K1', 'K1\0', 'K1\0']), toFixedString('K1', 3)),
    indexOf(materialize(['K1', 'K1\0', 'K1\0']), toNullable(toFixedString('K1', 3))),
    countEqual(materialize(['K1', 'K1\0', 'K1\0']), toFixedString('K1', 3)),
    countEqual(materialize(['K1', 'K1\0', 'K1\0']), toNullable(toFixedString('K1', 3)));
SELECT
    mapContainsKey(materialize(map('K1', 1)), toNullable(toFixedString('K1', 3))),
    mapContainsKey(materialize(map('K1\0', 1)), toNullable(toFixedString('K1', 3)));

-- The same among `Nullable` elements.
SELECT
    indexOf(materialize(['K1', NULL, 'K1\0']), toFixedString('K1', 3)),
    indexOf(materialize(['K1', NULL, 'K1\0']), toNullable(toFixedString('K1', 3)));

-- `LowCardinality` elements are looked up in the dictionary: `Nullable` changes nothing there either.
SELECT has(materialize(['K1']::Array(LowCardinality(String))), toNullable(toFixedString('K1', 3)))
    = has(materialize(['K1']::Array(LowCardinality(String))), toFixedString('K1', 3));

-- Numbers without a common type.
SELECT has(materialize([1]::Array(UInt64)), toNullable(1::Int64));
SELECT has(materialize([1]::Array(UInt64)), (SELECT 1::Int64));
SELECT indexOf(materialize([1]::Array(Float64)), toNullable(1::UInt64));
SELECT mapContainsKey(materialize(map(1::UInt64, 'a')), toNullable(1::Int64));

-- NaN is not equal to itself.
SELECT has(materialize([nan]), toNullable(nan));

-- A NULL constant is found only among NULL elements.
SELECT has(materialize([1, NULL]), CAST(NULL, 'Nullable(UInt8)'));
SELECT has(materialize([0]), CAST(NULL, 'Nullable(UInt8)'));

-- Intervals of different units are converted before they are compared.
SELECT indexOf(materialize([toIntervalSecond(1), toIntervalSecond(60)]), toNullable(toIntervalMinute(1)));

-- { echoOff }

DROP TABLE t_has_nullable_needle;
