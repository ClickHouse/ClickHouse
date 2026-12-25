-- Tags: no-replicated-database
-- no-replicated-database: a refreshable view with a non-replicated target is refused on a Replicated database

-- Every case writes the same rows into the target directly and through the alias.

DROP TABLE IF EXISTS mv_alias, mv_direct, rmv_alias, rmv_direct, src;
DROP TABLE IF EXISTS a_t, a_a_t, a_only, a_nested, a_check, a_dedup;
DROP TABLE IF EXISTS t, t_only, t_nested, t_check, t_dedup;

CREATE TABLE t (id UInt32, e String EPHEMERAL, d UInt32 DEFAULT length(e), m UInt32 MATERIALIZED length(e)) ENGINE = MergeTree ORDER BY id;
-- `a_a_t` is created before `a_t`, because an Alias of an existing Alias is refused.
CREATE TABLE a_a_t ENGINE = Alias('a_t');
CREATE TABLE a_t ENGINE = Alias('t');

SELECT 'VALUES';
INSERT INTO t (id, e) VALUES (1, 'hello'), (2, 'world!');
INSERT INTO a_t (id, e) VALUES (3, 'hello'), (4, 'world!');
SELECT id, d, m FROM t ORDER BY id;
TRUNCATE TABLE t;

SELECT 'INSERT SELECT';
INSERT INTO t (id, e) SELECT 1, 'hello';
INSERT INTO a_t (id, e) SELECT 2, 'hello';
SELECT id, d, m FROM t ORDER BY id;
TRUNCATE TABLE t;

SELECT 'async insert';
INSERT INTO t (id, e) SETTINGS async_insert = 1, wait_for_async_insert = 1 VALUES (1, 'hello');
INSERT INTO a_t (id, e) SETTINGS async_insert = 1, wait_for_async_insert = 1 VALUES (2, 'hello');
SELECT id, d, m FROM t ORDER BY id;
TRUNCATE TABLE t;

SELECT 'alias of an alias';
INSERT INTO t (id, e) VALUES (1, 'hello');
INSERT INTO a_a_t (id, e) VALUES (2, 'hello');
SELECT id, d, m FROM t ORDER BY id;
TRUNCATE TABLE t;

SELECT 'explicit value of a MATERIALIZED column';
INSERT INTO t (id, m) SETTINGS insert_allow_materialized_columns = 1 VALUES (1, 42);
INSERT INTO a_t (id, m) SETTINGS insert_allow_materialized_columns = 1 VALUES (2, 42);
SELECT id, d, m FROM t ORDER BY id;
TRUNCATE TABLE t;

SELECT 'materialized view';
CREATE TABLE src (id UInt32, e String) ENGINE = MergeTree ORDER BY id;
CREATE MATERIALIZED VIEW mv_direct TO t AS SELECT id, e FROM src;
CREATE MATERIALIZED VIEW mv_alias TO a_t AS SELECT id + 10 AS id, e FROM src;
INSERT INTO src VALUES (1, 'hello');
SELECT id, d, m FROM t ORDER BY id;
DROP TABLE mv_direct, mv_alias;
TRUNCATE TABLE t;

SELECT 'refreshable materialized view';
CREATE MATERIALIZED VIEW rmv_direct REFRESH EVERY 1 YEAR APPEND TO t EMPTY AS SELECT id, e FROM src;
CREATE MATERIALIZED VIEW rmv_alias REFRESH EVERY 1 YEAR APPEND TO a_t EMPTY AS SELECT id + 10 AS id, e FROM src;
SYSTEM REFRESH VIEW rmv_direct;
SYSTEM WAIT VIEW rmv_direct;
SYSTEM REFRESH VIEW rmv_alias;
SYSTEM WAIT VIEW rmv_alias;
SELECT id, d, m FROM t ORDER BY id;
DROP TABLE rmv_direct, rmv_alias, src;

SELECT 'only EPHEMERAL and MATERIALIZED columns';
CREATE TABLE t_only (e String EPHEMERAL, m UInt32 MATERIALIZED length(e)) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE a_only ENGINE = Alias('t_only');
INSERT INTO t_only (e) VALUES ('hello');
INSERT INTO a_only (e) VALUES ('world!');
SELECT m FROM t_only ORDER BY m;

SELECT 'Nested';
CREATE TABLE t_nested (id UInt32, e String EPHEMERAL, n Nested(a UInt32, b String), m UInt32 MATERIALIZED length(e)) ENGINE = MergeTree ORDER BY id;
CREATE TABLE a_nested ENGINE = Alias('t_nested');
INSERT INTO t_nested (id, e, n.a, n.b) VALUES (1, 'hello', [1, 2], ['x', 'y']);
INSERT INTO a_nested (id, e, n.a, n.b) VALUES (2, 'hello', [1, 2], ['x', 'y']);
SELECT id, n.a, n.b, m FROM t_nested ORDER BY id;

SELECT 'constraint on a MATERIALIZED column';
CREATE TABLE t_check (id UInt32, e String EPHEMERAL, m UInt32 MATERIALIZED length(e), CONSTRAINT c CHECK m > 0) ENGINE = MergeTree ORDER BY id;
CREATE TABLE a_check ENGINE = Alias('t_check');
INSERT INTO t_check (id, e) VALUES (1, 'hello');
INSERT INTO a_check (id, e) VALUES (2, 'hello');
SELECT id, m FROM t_check ORDER BY id;

SELECT 'a retry is deduplicated';
CREATE TABLE t_dedup (id UInt32, x DateTime64(9) MATERIALIZED now64(9)) ENGINE = MergeTree ORDER BY id SETTINGS non_replicated_deduplication_window = 100;
CREATE TABLE a_dedup ENGINE = Alias('t_dedup');
INSERT INTO a_dedup (id) VALUES (1);
INSERT INTO a_dedup (id) VALUES (1);
SELECT count() FROM t_dedup;

DROP TABLE a_a_t, a_t, a_only, a_nested, a_check, a_dedup;
DROP TABLE t, t_only, t_nested, t_check, t_dedup;
