-- an `ALTER` must not change the sorting key or the `WHERE` of a projection: its parts are sorted and filtered by them

DROP TABLE IF EXISTS t_projection_filter_alias;
DROP TABLE IF EXISTS t_projection_key_alias;
DROP TABLE IF EXISTS t_projection_time_zone;

CREATE TABLE t_projection_time_zone
(
    a UInt64,
    b UInt64,
    c DateTime('UTC') ALIAS b,
    PROJECTION p (SELECT a, count() WHERE toHour(c) = 0 GROUP BY a)
)
ENGINE = MergeTree ORDER BY tuple();

CREATE TABLE t_projection_filter_alias
(
    a UInt64,
    b UInt64,
    d UInt64,
    c UInt64 ALIAS b,
    e UInt64 ALIAS b,
    PROJECTION p_normal (SELECT a, c WHERE c = 1 ORDER BY a),
    PROJECTION p_aggregate (SELECT a, count() WHERE c = 1 GROUP BY a)
)
ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 1;

INSERT INTO t_projection_filter_alias (a, b, d) VALUES (1, 1, 2), (2, 2, 1);

ALTER TABLE t_projection_filter_alias MODIFY COLUMN c UInt64 ALIAS d; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

-- a new type of the `ALIAS` column changes its cast
ALTER TABLE t_projection_filter_alias MODIFY COLUMN c UInt8; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_projection_time_zone MODIFY COLUMN c DateTime('Etc/GMT-1'); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

-- a column that the parts do not have
ALTER TABLE t_projection_filter_alias ADD COLUMN f UInt64 DEFAULT 1;
ALTER TABLE t_projection_filter_alias MODIFY COLUMN c UInt64 ALIAS f; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

-- this does not change the `WHERE` of the projections
ALTER TABLE t_projection_filter_alias MODIFY COLUMN e UInt64 ALIAS d;

SELECT a, c FROM t_projection_filter_alias WHERE c = 1 ORDER BY a SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;
SELECT a, count() FROM t_projection_filter_alias WHERE c = 1 GROUP BY a ORDER BY a SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;

-- a change of a type is a mutation, and it builds the projections again
ALTER TABLE t_projection_filter_alias MODIFY COLUMN b UInt32 SETTINGS mutations_sync = 2;
SELECT a, c FROM t_projection_filter_alias WHERE c = 1 ORDER BY a;

-- without the projections the `ALTER` is possible
ALTER TABLE t_projection_filter_alias DROP PROJECTION p_normal, DROP PROJECTION p_aggregate, MODIFY COLUMN c UInt64 ALIAS d;
SELECT a, c FROM t_projection_filter_alias WHERE c = 1 ORDER BY a;

CREATE TABLE t_projection_key_alias
(
    a UInt64,
    b UInt64,
    d UInt64,
    c UInt64 ALIAS b,
    PROJECTION p (SELECT a, c ORDER BY c)
)
ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 1;

INSERT INTO t_projection_key_alias (a, b, d) VALUES (1, 1, 2), (2, 2, 1);

ALTER TABLE t_projection_key_alias MODIFY COLUMN c UInt64 ALIAS d; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

-- `MODIFY PROJECTION` builds the description again, the parts stay
ALTER TABLE t_projection_key_alias MODIFY COLUMN c UInt64 ALIAS d, MODIFY PROJECTION p (SELECT a, c ORDER BY c) WITH SETTINGS (index_granularity = 128); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

SELECT a, c FROM t_projection_key_alias WHERE c = 2 SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;

-- the parts have the old projection until `DROP PROJECTION` is done, so the same `ALTER` cannot add it again
ALTER TABLE t_projection_key_alias DROP PROJECTION p, MODIFY COLUMN c UInt64 ALIAS d, ADD PROJECTION p (SELECT a, c ORDER BY c); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t_projection_key_alias DROP PROJECTION p SETTINGS alter_sync = 2, mutations_sync = 2;
ALTER TABLE t_projection_key_alias MODIFY COLUMN c UInt64 ALIAS d, ADD PROJECTION p (SELECT a, c ORDER BY c);
ALTER TABLE t_projection_key_alias MATERIALIZE PROJECTION p SETTINGS mutations_sync = 2;
SELECT a, c FROM t_projection_key_alias WHERE c = 2 SETTINGS optimize_use_projections = 1, force_optimize_projection = 1;

DROP TABLE t_projection_filter_alias;
DROP TABLE t_projection_key_alias;
DROP TABLE t_projection_time_zone;
