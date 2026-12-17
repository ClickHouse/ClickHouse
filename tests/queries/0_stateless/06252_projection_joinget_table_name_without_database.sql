-- Tags: no-replicated-database
-- Tag no-replicated-database: there CREATE ... AS SELECT into a replicated engine is refused, and the Join tables hold rows only on the replica that inserted them

-- A projection over `joinGet` with a table name without a database reads the table of the database it was created in,
-- whatever the current database of the insert, merge, mutation or query.

DROP DATABASE IF EXISTS {CLICKHOUSE_DATABASE_1:Identifier};
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Atomic;

CREATE TABLE {CLICKHOUSE_DATABASE:Identifier}.jx (k UInt8, x UInt8) ENGINE = Join(ANY, LEFT, k);
INSERT INTO {CLICKHOUSE_DATABASE:Identifier}.jx VALUES (1, 1);
CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.jx (k UInt8, x UInt8) ENGINE = Join(ANY, LEFT, k);
INSERT INTO {CLICKHOUSE_DATABASE_1:Identifier}.jx VALUES (1, 7);

USE {CLICKHOUSE_DATABASE:Identifier};
SET optimize_use_projections = 1;

SELECT 'create';
CREATE TABLE t
(
    k UInt8,
    PROJECTION p (SELECT joinGet('jx', 'x', k) AS j, count() GROUP BY j),
    PROJECTION q (SELECT joinGetOrNull(jx, 'x', k) AS j, count() GROUP BY j)
)
ENGINE = MergeTree ORDER BY k;
SELECT name, replaceAll(query, currentDatabase(), 'db') FROM system.projections WHERE database = currentDatabase() AND table = 't' ORDER BY name;

INSERT INTO t VALUES (1);
USE {CLICKHOUSE_DATABASE_1:Identifier};
INSERT INTO {CLICKHOUSE_DATABASE:Identifier}.t VALUES (1);
SELECT 'query from the other database';
SELECT joinGet('jx', 'x', k) AS j, count() FROM {CLICKHOUSE_DATABASE:Identifier}.t GROUP BY j;
SELECT joinGet('jx', 'x', k) AS j, count() FROM {CLICKHOUSE_DATABASE:Identifier}.t GROUP BY j SETTINGS optimize_use_projections = 0;
USE {CLICKHOUSE_DATABASE:Identifier};
SELECT 'query from the database of the table';
SELECT DISTINCT COLUMNS('^joinGet') FROM mergeTreeProjection(currentDatabase(), t, p) ORDER BY ALL;
SELECT joinGet('jx', 'x', k) AS j, count() FROM t GROUP BY j SETTINGS force_optimize_projection = 1;
SELECT joinGetOrNull(jx, 'x', k) AS j, count() FROM t GROUP BY j SETTINGS force_optimize_projection = 1;
SELECT joinGet('jx', 'x', k) AS j, count() FROM t GROUP BY j SETTINGS optimize_use_projections = 0;

SELECT 'create as select';
CREATE TABLE c (k UInt8, PROJECTION p (SELECT joinGet('jx', 'x', k) AS j, count() GROUP BY j)) ENGINE = MergeTree ORDER BY k AS SELECT 1;
SELECT joinGet('jx', 'x', k) AS j, count() FROM c GROUP BY j SETTINGS force_optimize_projection = 1;

SELECT 'merge that rebuilds the projection';
CREATE TABLE r (k UInt8, v UInt8, PROJECTION p (SELECT joinGet('jx', 'x', k) AS j, count() GROUP BY j))
ENGINE = ReplacingMergeTree ORDER BY k SETTINGS deduplicate_merge_projection_mode = 'rebuild';
INSERT INTO r VALUES (1, 1);
INSERT INTO r VALUES (1, 2);
OPTIMIZE TABLE r FINAL;
SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'r' AND active;
SELECT joinGet('jx', 'x', k) AS j, count() FROM r GROUP BY j SETTINGS force_optimize_projection = 1;

SELECT 'alter';
CREATE TABLE a (k UInt8) ENGINE = MergeTree ORDER BY k;
INSERT INTO a VALUES (1);
ALTER TABLE a ADD PROJECTION p (SELECT joinGet(jx, 'x', k) AS j, count() GROUP BY j);
ALTER TABLE a MATERIALIZE PROJECTION p SETTINGS mutations_sync = 2;
SELECT name, replaceAll(query, currentDatabase(), 'db') FROM system.projections WHERE database = currentDatabase() AND table = 'a';
SELECT joinGet(jx, 'x', k) AS j, count() FROM a GROUP BY j SETTINGS force_optimize_projection = 1;

SELECT 'alias';
CREATE TABLE al (k UInt8, PROJECTION p (WITH 'jx' AS name SELECT joinGet(name, 'x', k) AS j, count() GROUP BY j)) ENGINE = MergeTree ORDER BY k; -- { serverError BAD_ARGUMENTS }
CREATE TABLE al2 (k UInt8, PROJECTION p (WITH CAST(tuple('jx'), 'Tuple(jx String)') AS db SELECT joinGet(db.jx, 'x', k) AS j, count() GROUP BY j)) ENGINE = MergeTree ORDER BY k; -- { serverError BAD_ARGUMENTS }
CREATE TABLE al3 (k UInt8, PROJECTION p (WITH name -> joinGet(name, 'x', k) AS f SELECT f('jx') AS j, count() GROUP BY j)) ENGINE = MergeTree ORDER BY k; -- { serverError BAD_ARGUMENTS }
CREATE TABLE al4 (k UInt8, PROJECTION p (WITH n -> joinGet(n.jx, 'x', k) AS f SELECT f(CAST(tuple('jx'), 'Tuple(jx String)')) AS j, count() GROUP BY j)) ENGINE = MergeTree ORDER BY k; -- { serverError BAD_ARGUMENTS }
CREATE TABLE al6 (k UInt8, PROJECTION p (WITH 42 AS joinGet SELECT joinGet('jx', 'x', k) AS j, count() GROUP BY j)) ENGINE = MergeTree ORDER BY k; -- { serverError BAD_ARGUMENTS }
CREATE TABLE al7 (k UInt8, PROJECTION p (WITH 'jx' AS name SELECT k + (SELECT joinGet(name, 'x', toUInt8(1))) AS j, count() GROUP BY j)) ENGINE = MergeTree ORDER BY k; -- { serverError BAD_ARGUMENTS }
CREATE TABLE al8 (k UInt8, PROJECTION p (SELECT joinGet('jx' AS name, 'x', k) AS j, k + length(name) AS n, count() GROUP BY j, n)) ENGINE = MergeTree ORDER BY k; -- { serverError BAD_ARGUMENTS }
CREATE TABLE al9 (k UInt8, PROJECTION p (SELECT joinGet(jx AS name, 'x', k) AS j, count() GROUP BY j)) ENGINE = MergeTree ORDER BY k; -- { serverError BAD_ARGUMENTS }

SELECT 'alias named like the database';
CREATE TABLE jx2 (k UInt8, x UInt8) ENGINE = Join(ANY, LEFT, k);
INSERT INTO jx2 VALUES (1, 9);
CREATE TABLE ad (k UInt8, PROJECTION p (WITH CAST(tuple('jx2'), 'Tuple(jx String)') AS {CLICKHOUSE_DATABASE:Identifier} SELECT joinGet(jx, 'x', k) AS j, count() GROUP BY j)) ENGINE = MergeTree ORDER BY k;
INSERT INTO ad VALUES (1);
SELECT DISTINCT COLUMNS('^joinGet') FROM mergeTreeProjection(currentDatabase(), ad, p);

SELECT 'lambda named like joinGet';
CREATE TABLE lj (k UInt8, PROJECTION p (WITH s -> length(s) AS joinGetLength SELECT joinGetLength('jx') + k AS x, count() GROUP BY x)) ENGINE = MergeTree ORDER BY k;
ALTER TABLE lj ADD PROJECTION p2 (WITH s -> length(s) AS joinGetOrNullLength SELECT joinGetOrNullLength('jx') + k AS x, count() GROUP BY x);
INSERT INTO lj VALUES (1);
SELECT DISTINCT COLUMNS('^plus') FROM mergeTreeProjection(currentDatabase(), lj, p);
SELECT DISTINCT COLUMNS('^plus') FROM mergeTreeProjection(currentDatabase(), lj, p2);

SELECT 'expression';
CREATE TABLE cx (k UInt8, PROJECTION p (SELECT joinGet(concat('j', 'x'), 'x', k) AS j, count() GROUP BY j)) ENGINE = MergeTree ORDER BY k; -- { serverError BAD_ARGUMENTS }
ALTER TABLE a ADD PROJECTION p2 (SELECT joinGet(concat('j', 'x'), 'x', k) AS j, count() GROUP BY j); -- { serverError BAD_ARGUMENTS }

DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
