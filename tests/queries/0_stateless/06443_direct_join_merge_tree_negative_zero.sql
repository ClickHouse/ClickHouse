-- `-0.` and `0.` are equal, so a direct join over a `MergeTree` table has to match them, like the hash join does.

SET join_algorithm = 'direct', join_use_nulls = 0;
SET allow_suspicious_low_cardinality_types = 1;

DROP TABLE IF EXISTS t_direct_zero_positive;
DROP TABLE IF EXISTS t_direct_zero_negative;
DROP TABLE IF EXISTS t_direct_zero_both;
DROP TABLE IF EXISTS t_direct_zero_types;

CREATE TABLE t_direct_zero_positive (k Float64, v String) ENGINE = MergeTree ORDER BY k;
CREATE TABLE t_direct_zero_negative (k Float64, v String) ENGINE = MergeTree ORDER BY k;
CREATE TABLE t_direct_zero_both (k Float64, v String) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_direct_zero_positive VALUES (0., 'positive'), (1., 'one');
INSERT INTO t_direct_zero_negative VALUES (-0., 'negative'), (1., 'one');
INSERT INTO t_direct_zero_both VALUES (0., 'positive'), (-0., 'negative'), (1., 'one');

SELECT 'direct join used', count() > 0
FROM (EXPLAIN actions = 1 SELECT l.k, r.v FROM (SELECT arrayJoin([0., -0., 1., 2.]) AS k) AS l INNER JOIN t_direct_zero_positive AS r ON l.k = r.k)
WHERE explain ILIKE '%DirectKeyValueJoin%';

-- The joined columns keep the sign that is stored on each side.
SELECT 'stored 0.';
SELECT 'inner', toString(l.k), toString(r.k), r.v FROM (SELECT arrayJoin([0., -0., 1., 2.]) AS k) AS l INNER JOIN t_direct_zero_positive AS r ON l.k = r.k ORDER BY ALL;
SELECT 'left', toString(l.k), toString(r.k), r.v FROM (SELECT arrayJoin([0., -0., 1., 2.]) AS k) AS l LEFT JOIN t_direct_zero_positive AS r ON l.k = r.k ORDER BY ALL;
SELECT 'left semi', toString(l.k), toString(r.k), r.v FROM (SELECT arrayJoin([0., -0., 1., 2.]) AS k) AS l LEFT SEMI JOIN t_direct_zero_positive AS r ON l.k = r.k ORDER BY ALL;
SELECT 'left anti', toString(l.k), toString(r.k), r.v FROM (SELECT arrayJoin([0., -0., 1., 2.]) AS k) AS l LEFT ANTI JOIN t_direct_zero_positive AS r ON l.k = r.k ORDER BY ALL;

SELECT 'stored -0.';
SELECT 'inner', toString(l.k), toString(r.k), r.v FROM (SELECT arrayJoin([0., -0., 1., 2.]) AS k) AS l INNER JOIN t_direct_zero_negative AS r ON l.k = r.k ORDER BY ALL;
SELECT 'left', toString(l.k), toString(r.k), r.v FROM (SELECT arrayJoin([0., -0., 1., 2.]) AS k) AS l LEFT JOIN t_direct_zero_negative AS r ON l.k = r.k ORDER BY ALL;
SELECT 'left semi', toString(l.k), toString(r.k), r.v FROM (SELECT arrayJoin([0., -0., 1., 2.]) AS k) AS l LEFT SEMI JOIN t_direct_zero_negative AS r ON l.k = r.k ORDER BY ALL;
SELECT 'left anti', toString(l.k), toString(r.k), r.v FROM (SELECT arrayJoin([0., -0., 1., 2.]) AS k) AS l LEFT ANTI JOIN t_direct_zero_negative AS r ON l.k = r.k ORDER BY ALL;

-- Each zero of the left side matches both stored zeros.
SELECT 'stored 0. and -0.';
SELECT 'inner', toString(l.k), toString(r.k), r.v FROM (SELECT arrayJoin([0., -0., 1., 2.]) AS k) AS l INNER JOIN t_direct_zero_both AS r ON l.k = r.k ORDER BY ALL;

CREATE TABLE t_direct_zero_types
(
    f32 Float32,
    bf16 BFloat16,
    n Nullable(Float64),
    lc LowCardinality(Float64),
    t Tuple(Float64, UInt8),
    a Array(Float64)
)
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_direct_zero_types VALUES (0., 0., 0., 0., (0., 1), [1., 0.]);

SELECT 'key types';
SELECT 'Float32', count() FROM (SELECT -0.::Float32 AS k) AS l INNER JOIN t_direct_zero_types AS r ON l.k = r.f32;
SELECT 'BFloat16', count() FROM (SELECT -0.::BFloat16 AS k) AS l INNER JOIN t_direct_zero_types AS r ON l.k = r.bf16;
SELECT 'Nullable(Float64)', count() FROM (SELECT -0.::Nullable(Float64) AS k) AS l INNER JOIN t_direct_zero_types AS r ON l.k = r.n;
SELECT 'LowCardinality(Float64)', count() FROM (SELECT -0.::LowCardinality(Float64) AS k) AS l INNER JOIN t_direct_zero_types AS r ON l.k = r.lc;
SELECT 'Tuple(Float64, UInt8)', count() FROM (SELECT (-0., 1)::Tuple(Float64, UInt8) AS k) AS l INNER JOIN t_direct_zero_types AS r ON l.k = r.t;
SELECT 'Array(Float64)', count() FROM (SELECT [1., -0.]::Array(Float64) AS k) AS l INNER JOIN t_direct_zero_types AS r ON l.k = r.a;
-- The right key is cast to the type of the left key before the lookup.
SELECT 'Nullable(Float64) = Float64', count() FROM (SELECT -0.::Nullable(Float64) AS k) AS l INNER JOIN t_direct_zero_positive AS r ON l.k = r.k;

DROP TABLE t_direct_zero_positive;
DROP TABLE t_direct_zero_negative;
DROP TABLE t_direct_zero_both;
DROP TABLE t_direct_zero_types;
