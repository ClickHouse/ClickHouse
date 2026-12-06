-- A column TTL makes a merge or MATERIALIZE TTL recompute the MATERIALIZED columns that read the reset column.
-- A member of a Nested column shares its array sizes with the other members, so a row whose recomputed array
-- would have other sizes keeps its stored value.
-- The TTL is added after the INSERT, so no background TTL merge runs before OPTIMIZE.

DROP TABLE IF EXISTS t_ttl_nested_wide;
DROP TABLE IF EXISTS t_ttl_nested_compact;
DROP TABLE IF EXISTS t_ttl_nested_mutation;
DROP TABLE IF EXISTS t_ttl_nested_alone;
DROP TABLE IF EXISTS t_ttl_nested_recomputed;
DROP TABLE IF EXISTS t_ttl_nested_recomputed_mutation;
DROP TABLE IF EXISTS t_ttl_nested_unequal;
DROP TABLE IF EXISTS t_ttl_nested_unequal_mutation;
DROP TABLE IF EXISTS t_ttl_nested_unshared;

CREATE TABLE t_ttl_nested_wide
(
    k UInt32,
    `n.a` Array(UInt32),
    `n.b` Array(UInt32),
    d UInt32,
    `n.c` Array(UInt32) MATERIALIZED arrayResize([d + 1], if(k = 1, length(`n.a`), d)),
    `n.e` Array(UInt32) MATERIALIZED arrayMap(x -> x + d, `n.a`),
    `x.y` Array(UInt32) MATERIALIZED arrayResize([d + 1], d)
)
ENGINE = MergeTree ORDER BY k
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, share_nested_offsets = 1;

INSERT INTO t_ttl_nested_wide (k, `n.a`, `n.b`, d) VALUES (1, [1, 2], [3, 4], 2), (2, [5], [6], 1);
ALTER TABLE t_ttl_nested_wide MODIFY COLUMN d UInt32 TTL toDateTime('2000-01-01 00:00:00', 'UTC') + k SETTINGS materialize_ttl_after_modify = 0;
OPTIMIZE TABLE t_ttl_nested_wide FINAL;
SELECT 'wide', k, `n.a`, `n.b`, d, `n.c`, `n.e`, `x.y` FROM t_ttl_nested_wide ORDER BY k;

CREATE TABLE t_ttl_nested_compact
(
    k UInt32,
    `n.a` Array(UInt32),
    `n.b` Array(UInt32),
    d UInt32,
    `n.c` Array(UInt32) MATERIALIZED arrayResize([d + 1], if(k = 1, length(`n.a`), d)),
    `n.e` Array(UInt32) MATERIALIZED arrayMap(x -> x + d, `n.a`),
    `x.y` Array(UInt32) MATERIALIZED arrayResize([d + 1], d)
)
ENGINE = MergeTree ORDER BY k
SETTINGS min_bytes_for_wide_part = '10G', min_rows_for_wide_part = 1000000, share_nested_offsets = 1;

INSERT INTO t_ttl_nested_compact (k, `n.a`, `n.b`, d) VALUES (1, [1, 2], [3, 4], 2), (2, [5], [6], 1);
ALTER TABLE t_ttl_nested_compact MODIFY COLUMN d UInt32 TTL toDateTime('2000-01-01 00:00:00', 'UTC') + k SETTINGS materialize_ttl_after_modify = 0;
OPTIMIZE TABLE t_ttl_nested_compact FINAL;
SELECT 'compact', k, `n.a`, `n.b`, d, `n.c`, `n.e`, `x.y` FROM t_ttl_nested_compact ORDER BY k;

-- MATERIALIZE TTL reads only the reset column, the recomputed columns and their inputs.
CREATE TABLE t_ttl_nested_mutation
(
    k UInt32,
    `n.a` Array(UInt32),
    `n.b` Array(UInt32),
    d UInt32,
    `n.c` Array(UInt32) MATERIALIZED arrayResize([d + 1], if(k = 1, length(`n.a`), d)),
    `n.e` Array(UInt32) MATERIALIZED arrayMap(x -> x + d, `n.a`),
    `x.y` Array(UInt32) MATERIALIZED arrayResize([d + 1], d)
)
ENGINE = MergeTree ORDER BY k
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, share_nested_offsets = 1;

INSERT INTO t_ttl_nested_mutation (k, `n.a`, `n.b`, d) VALUES (1, [1, 2], [3, 4], 2), (2, [5], [6], 1);
ALTER TABLE t_ttl_nested_mutation MODIFY COLUMN d UInt32 TTL toDateTime('2000-01-01 00:00:00', 'UTC') + k SETTINGS materialize_ttl_after_modify = 0;
ALTER TABLE t_ttl_nested_mutation MATERIALIZE TTL SETTINGS mutations_sync = 2;
SELECT 'mutation', k, `n.a`, `n.b`, d, `n.c`, `n.e`, `x.y` FROM t_ttl_nested_mutation ORDER BY k;

-- Here MATERIALIZE TTL reads no other member of `n`, so only the stored value of `n.c` has the sizes.
CREATE TABLE t_ttl_nested_alone
(
    k UInt32,
    `n.a` Array(UInt32),
    `n.b` Array(UInt32),
    d UInt32,
    `n.c` Array(UInt32) MATERIALIZED arrayResize([d + 1], d)
)
ENGINE = MergeTree ORDER BY k
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, share_nested_offsets = 1;

INSERT INTO t_ttl_nested_alone (k, `n.a`, `n.b`, d) VALUES (1, [1, 2], [3, 4], 2), (2, [5], [6], 1);
ALTER TABLE t_ttl_nested_alone MODIFY COLUMN d UInt32 TTL toDateTime('2000-01-01 00:00:00', 'UTC') + k SETTINGS materialize_ttl_after_modify = 0;
ALTER TABLE t_ttl_nested_alone MATERIALIZE TTL SETTINGS mutations_sync = 2;
SELECT 'alone', k, `n.a`, `n.b`, d, `n.c` FROM t_ttl_nested_alone ORDER BY k;

-- Every member of `m` is recomputed: a row whose sizes the recompute would change keeps the stored values of both.
-- No part stores `l.b`, so the recompute of `l.a` changes its sizes, as for an array outside a `Nested` column.
CREATE TABLE t_ttl_nested_recomputed
(
    k UInt32,
    d UInt32,
    `m.p` Array(UInt32) MATERIALIZED arrayResize([d + 1], d),
    `m.q` Array(UInt32) MATERIALIZED arrayResize([d + 2], d),
    `l.a` Array(UInt32) MATERIALIZED arrayResize([d + 1], d)
)
ENGINE = MergeTree ORDER BY k
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, share_nested_offsets = 1;

INSERT INTO t_ttl_nested_recomputed (k, d) VALUES (1, 2), (2, 1);
ALTER TABLE t_ttl_nested_recomputed ADD COLUMN `l.b` Array(UInt32);
ALTER TABLE t_ttl_nested_recomputed MODIFY COLUMN d UInt32 TTL toDateTime('2000-01-01 00:00:00', 'UTC') + k SETTINGS materialize_ttl_after_modify = 0;
OPTIMIZE TABLE t_ttl_nested_recomputed FINAL;
SELECT 'recomputed', k, d, `m.p`, `m.q`, `l.a`, `l.b` FROM t_ttl_nested_recomputed ORDER BY k;

-- The same in MATERIALIZE TTL, which neither reads nor writes `l.b`.
CREATE TABLE t_ttl_nested_recomputed_mutation
(
    k UInt32,
    d UInt32,
    `m.p` Array(UInt32) MATERIALIZED arrayResize([d + 1], d),
    `m.q` Array(UInt32) MATERIALIZED arrayResize([d + 2], d),
    `l.a` Array(UInt32) MATERIALIZED arrayResize([d + 1], d)
)
ENGINE = MergeTree ORDER BY k
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, share_nested_offsets = 1;

INSERT INTO t_ttl_nested_recomputed_mutation (k, d) VALUES (1, 2), (2, 1);
ALTER TABLE t_ttl_nested_recomputed_mutation ADD COLUMN `l.b` Array(UInt32);
ALTER TABLE t_ttl_nested_recomputed_mutation MODIFY COLUMN d UInt32 TTL toDateTime('2000-01-01 00:00:00', 'UTC') + k SETTINGS materialize_ttl_after_modify = 0;
ALTER TABLE t_ttl_nested_recomputed_mutation MATERIALIZE TTL SETTINGS mutations_sync = 2;
SELECT 'recomputed_mutation', k, d, `m.p`, `m.q`, `l.a`, `l.b` FROM t_ttl_nested_recomputed_mutation ORDER BY k;

-- The members of `p` are recomputed from columns whose TTLs expire at different times, `p.c` one level later (it
-- reads `c`). A row where a member would get other sizes keeps its stored value, and `z` reads the kept `p.b`.
CREATE TABLE t_ttl_nested_unequal
(
    k UInt32,
    a UInt32,
    b UInt32,
    c UInt32 MATERIALIZED b,
    `p.a` Array(UInt32) MATERIALIZED arrayResize([a], a),
    `p.b` Array(UInt32) MATERIALIZED arrayResize([b], if(k = 1, b, a)),
    `p.c` Array(UInt32) MATERIALIZED arrayResize([c], if(k = 1, c, a)),
    z UInt32 MATERIALIZED length(`p.b`)
)
ENGINE = MergeTree ORDER BY k
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, share_nested_offsets = 1;

INSERT INTO t_ttl_nested_unequal (k, a, b) VALUES (1, 2, 2), (2, 1, 1);
ALTER TABLE t_ttl_nested_unequal
    MODIFY COLUMN a UInt32 TTL toDateTime('2100-01-01 00:00:00', 'UTC') + k,
    MODIFY COLUMN b UInt32 TTL toDateTime('2000-01-01 00:00:00', 'UTC') + k
    SETTINGS materialize_ttl_after_modify = 0;
OPTIMIZE TABLE t_ttl_nested_unequal FINAL;
SELECT 'unequal', k, a, b, c, `p.a`, `p.b`, `p.c`, z FROM t_ttl_nested_unequal ORDER BY k;

CREATE TABLE t_ttl_nested_unequal_mutation
(
    k UInt32,
    a UInt32,
    b UInt32,
    c UInt32 MATERIALIZED b,
    `p.a` Array(UInt32) MATERIALIZED arrayResize([a], a),
    `p.b` Array(UInt32) MATERIALIZED arrayResize([b], if(k = 1, b, a)),
    `p.c` Array(UInt32) MATERIALIZED arrayResize([c], if(k = 1, c, a)),
    z UInt32 MATERIALIZED length(`p.b`)
)
ENGINE = MergeTree ORDER BY k
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, share_nested_offsets = 1;

INSERT INTO t_ttl_nested_unequal_mutation (k, a, b) VALUES (1, 2, 2), (2, 1, 1);
ALTER TABLE t_ttl_nested_unequal_mutation
    MODIFY COLUMN a UInt32 TTL toDateTime('2100-01-01 00:00:00', 'UTC') + k,
    MODIFY COLUMN b UInt32 TTL toDateTime('2000-01-01 00:00:00', 'UTC') + k
    SETTINGS materialize_ttl_after_modify = 0;
ALTER TABLE t_ttl_nested_unequal_mutation MATERIALIZE TTL SETTINGS mutations_sync = 2;
SELECT 'unequal_mutation', k, a, b, c, `p.a`, `p.b`, `p.c`, z FROM t_ttl_nested_unequal_mutation ORDER BY k;

-- Without shared offsets, each member has its own sizes.
CREATE TABLE t_ttl_nested_unshared
(
    k UInt32,
    `n.a` Array(UInt32),
    `n.b` Array(UInt32),
    d UInt32,
    `n.c` Array(UInt32) MATERIALIZED arrayResize([d + 1], if(k = 1, length(`n.a`), d)),
    `n.e` Array(UInt32) MATERIALIZED arrayMap(x -> x + d, `n.a`),
    `x.y` Array(UInt32) MATERIALIZED arrayResize([d + 1], d)
)
ENGINE = MergeTree ORDER BY k
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, share_nested_offsets = 0;

INSERT INTO t_ttl_nested_unshared (k, `n.a`, `n.b`, d) VALUES (1, [1, 2], [3, 4], 2), (2, [5], [6], 1);
ALTER TABLE t_ttl_nested_unshared MODIFY COLUMN d UInt32 TTL toDateTime('2000-01-01 00:00:00', 'UTC') + k SETTINGS materialize_ttl_after_modify = 0;
OPTIMIZE TABLE t_ttl_nested_unshared FINAL;
SELECT 'unshared', k, `n.a`, `n.b`, d, `n.c`, `n.e`, `x.y` FROM t_ttl_nested_unshared ORDER BY k;

DROP TABLE t_ttl_nested_wide;
DROP TABLE t_ttl_nested_compact;
DROP TABLE t_ttl_nested_mutation;
DROP TABLE t_ttl_nested_alone;
DROP TABLE t_ttl_nested_recomputed;
DROP TABLE t_ttl_nested_recomputed_mutation;
DROP TABLE t_ttl_nested_unequal;
DROP TABLE t_ttl_nested_unequal_mutation;
DROP TABLE t_ttl_nested_unshared;
