-- A `Nullable` source inserted into an `EPHEMERAL` `SimpleAggregateFunction` column with `insert_null_as_default`
-- must not wrap the `SimpleAggregateFunction` into `Nullable`, both directly and through a materialized view.

DROP TABLE IF EXISTS t_saf_ephemeral;
DROP TABLE IF EXISTS t_saf_ephemeral_src;
DROP TABLE IF EXISTS t_saf_ephemeral_mv;

CREATE TABLE t_saf_ephemeral
(
    e SimpleAggregateFunction(sum, UInt64) EPHEMERAL,
    y UInt64 DEFAULT e
) ENGINE = Memory;

INSERT INTO t_saf_ephemeral (e) SELECT toNullable(toUInt64(5)) SETTINGS insert_null_as_default = 1;
SELECT y FROM t_saf_ephemeral ORDER BY y;

CREATE TABLE t_saf_ephemeral_src (x Nullable(UInt64)) ENGINE = Memory;
CREATE MATERIALIZED VIEW t_saf_ephemeral_mv TO t_saf_ephemeral (e Nullable(UInt64)) AS SELECT x AS e FROM t_saf_ephemeral_src;
INSERT INTO t_saf_ephemeral_src SETTINGS insert_null_as_default = 1 VALUES (7);
SELECT y FROM t_saf_ephemeral ORDER BY y;

DROP TABLE t_saf_ephemeral_mv;
DROP TABLE t_saf_ephemeral_src;
DROP TABLE t_saf_ephemeral;
