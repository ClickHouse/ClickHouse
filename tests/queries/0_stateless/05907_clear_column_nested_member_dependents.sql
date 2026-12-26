-- CLEAR COLUMN of a Nested member: the member then reads defaults sized by the shared offsets of a stored sibling,
-- and the MATERIALIZED columns and projections rebuilt by the mutation must see the same value.
-- The case of the PR description, then one case per branch of the choice of that sibling. The first case uses a Wide
-- part, the second Compact parts, the others leave the part type to the server and the randomized MergeTree settings.
-- The branch with a sibling written by another mutation of the same ALTER is in 05908 (a Replicated database refuses it).

SET mutations_sync = 2;

DROP TABLE IF EXISTS t_stored;
DROP TABLE IF EXISTS t_per_part;
DROP TABLE IF EXISTS t_all_cleared;
DROP TABLE IF EXISTS t_unshared;
DROP TABLE IF EXISTS t_materialized_member;
DROP TABLE IF EXISTS t_member_ttl;

SELECT '-- a stored sibling gives the sizes';

CREATE TABLE t_stored
(
    k UInt32,
    n Nested(a UInt32, b UInt32),
    m Array(UInt32) MATERIALIZED arrayMap(x -> x + 1, n.a),
    PROJECTION p (SELECT k, sum(length(n.a)), sum(arraySum(n.a)) GROUP BY k)
)
ENGINE = MergeTree ORDER BY k
SETTINGS share_nested_offsets = 1, min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_stored (k, n.a, n.b) VALUES (1, [1, 2], [3, 4]), (2, [5], [6]), (3, [], []);
ALTER TABLE t_stored CLEAR COLUMN n.a;
SELECT k, n.a, n.b, m, m = arrayMap(x -> x + 1, n.a) FROM t_stored ORDER BY k;
SELECT k, sum(length(n.a)), sum(arraySum(n.a)) FROM t_stored GROUP BY k ORDER BY k
SETTINGS optimize_use_projections = 1, force_optimize_projection = 1, optimize_functions_to_subcolumns = 0;

SELECT '-- one part stores the sibling, the other does not';

CREATE TABLE t_per_part (k UInt32, n Nested(a UInt32), m Array(UInt32) MATERIALIZED arrayMap(x -> x + 1, n.a))
ENGINE = MergeTree PARTITION BY k ORDER BY k
SETTINGS share_nested_offsets = 1, min_bytes_for_wide_part = 1000000000, min_rows_for_wide_part = 1000000000;

INSERT INTO t_per_part (k, n.a) VALUES (1, [1, 2]);
ALTER TABLE t_per_part ADD COLUMN n.b Array(UInt32);
INSERT INTO t_per_part (k, n.a, n.b) VALUES (2, [3], [4]);
ALTER TABLE t_per_part CLEAR COLUMN n.a;
SELECT k, n.a, n.b, m FROM t_per_part ORDER BY k;

SELECT '-- the sibling is cleared too';

CREATE TABLE t_all_cleared (k UInt32, n Nested(a UInt32, b UInt32), m Array(UInt32) MATERIALIZED arrayMap(x -> x + 1, n.a))
ENGINE = MergeTree ORDER BY k
SETTINGS share_nested_offsets = 1;

INSERT INTO t_all_cleared (k, n.a, n.b) VALUES (1, [1, 2], [3, 4]);
ALTER TABLE t_all_cleared CLEAR COLUMN n.a, CLEAR COLUMN n.b;
SELECT k, n.a, n.b, m FROM t_all_cleared;

SELECT '-- offsets are not shared';

CREATE TABLE t_unshared (k UInt32, n Nested(a UInt32, b UInt32), m Array(UInt32) MATERIALIZED arrayMap(x -> x + 1, n.a))
ENGINE = MergeTree ORDER BY k
SETTINGS share_nested_offsets = 0;

INSERT INTO t_unshared (k, n.a, n.b) VALUES (1, [1, 2], [3, 4]);
ALTER TABLE t_unshared CLEAR COLUMN n.a;
SELECT k, n.a, n.b, m FROM t_unshared;

SELECT '-- a MATERIALIZED member over the cleared one is recomputed after it';

CREATE TABLE t_materialized_member
(
    k UInt32,
    `n.a` Array(UInt32),
    `n.c` Array(UInt32) MATERIALIZED arrayMap(x -> x * 2, `n.a`),
    m Array(UInt32) MATERIALIZED arrayMap(x -> x + 1, `n.a`)
)
ENGINE = MergeTree ORDER BY k
SETTINGS share_nested_offsets = 1;

INSERT INTO t_materialized_member (k, `n.a`) VALUES (1, [1, 2]);
ALTER TABLE t_materialized_member CLEAR COLUMN `n.a`;
SELECT k, `n.a`, `n.c`, m FROM t_materialized_member;

SELECT '-- a column TTL of the sibling, which has no default expression';

CREATE TABLE t_member_ttl
(
    k UInt32,
    `n.a` Array(UInt32),
    `n.b` Array(UInt32) TTL toDateTime('2100-01-01 00:00:00', 'UTC') + length(`n.a`),
    m Array(UInt32) MATERIALIZED arrayMap(x -> x + 1, `n.a`)
)
ENGINE = MergeTree ORDER BY k
SETTINGS share_nested_offsets = 1;

INSERT INTO t_member_ttl (k, `n.a`, `n.b`) VALUES (1, [1, 2], [3, 4]);
ALTER TABLE t_member_ttl CLEAR COLUMN `n.a`;
SELECT k, `n.a`, `n.b`, m, m = arrayMap(x -> x + 1, `n.a`) FROM t_member_ttl;

DROP TABLE t_stored;
DROP TABLE t_per_part;
DROP TABLE t_all_cleared;
DROP TABLE t_unshared;
DROP TABLE t_materialized_member;
DROP TABLE t_member_ttl;
