-- Tags: shard, no-replicated-database
-- no-replicated-database: a refreshable view with a non-replicated target is refused on a Replicated database

-- An `additional_table_filters` entry keyed by a table's alias applies in the query of a materialized view and of `INSERT ... RETURNING`.

CREATE TABLE a (n UInt64) ENGINE = MergeTree ORDER BY n;
CREATE TABLE o (n UInt64) ENGINE = MergeTree ORDER BY n;
CREATE TABLE a_refresh (n UInt64) ENGINE = MergeTree ORDER BY n;
CREATE TABLE dst (name String, n UInt64) ENGINE = MergeTree ORDER BY (name, n);

INSERT INTO o RETURNING (SELECT 'returning', arraySort(groupArray(n)) FROM o AS t) SETTINGS additional_table_filters = {'t': 'n != 2'} VALUES (1), (2), (3);

CREATE MATERIALIZED VIEW mv_own TO dst AS SELECT 'own filter, source' AS name, n FROM a AS t SETTINGS additional_table_filters = {'t': 'n != 2'};
CREATE MATERIALIZED VIEW mv_own_join TO dst AS SELECT 'own filters, self join' AS name, l.n AS n FROM a AS l JOIN a AS r ON l.n = r.n
    SETTINGS additional_table_filters = {'l': 'n != 1', 'r': 'n != 2'};
CREATE MATERIALIZED VIEW mv_own_in TO dst AS SELECT 'own filter, source in IN' AS name, n FROM a WHERE n IN (SELECT n FROM a AS s)
    SETTINGS additional_table_filters = {'s': 'n != 2'};
CREATE MATERIALIZED VIEW mv_join TO dst AS SELECT 'filter of the insert, joined table' AS name, a.n AS n FROM a JOIN o AS j ON a.n = j.n;
CREATE MATERIALIZED VIEW mv_in TO dst AS SELECT 'filter of the insert, IN' AS name, n FROM a WHERE n IN (SELECT n FROM o AS i);
CREATE MATERIALIZED VIEW mv_source TO dst AS SELECT 'filter of the insert, source' AS name, n FROM a AS src;
INSERT INTO a SETTINGS additional_table_filters = {'j': 'n != 2', 'i': 'n != 1', 'src': 'n != 2'} VALUES (1), (2), (3);

-- A refreshable view that appends to the source of a materialized view, and one that reads its target.
CREATE MATERIALIZED VIEW mv_refresh TO dst AS SELECT 'own filter, refreshable source' AS name, n FROM a_refresh AS t
    SETTINGS additional_table_filters = {'t': 'n != 2'};
CREATE MATERIALIZED VIEW rmv_append REFRESH EVERY 1 YEAR APPEND TO a_refresh EMPTY AS SELECT number + 1 AS n FROM numbers(3);
CREATE MATERIALIZED VIEW rmv_read REFRESH EVERY 1 YEAR APPEND TO dst EMPTY
    AS SELECT 'refreshable reading the target' AS name, d.n AS n FROM dst AS d WHERE d.name = 'own filter, source' SETTINGS additional_table_filters = {'d': 'n != 3'};
SYSTEM REFRESH VIEW rmv_append;
SYSTEM WAIT VIEW rmv_append;
SYSTEM REFRESH VIEW rmv_read;
SYSTEM WAIT VIEW rmv_read;

SELECT name, arraySort(groupArray(n)) FROM dst GROUP BY name ORDER BY name;

DROP TABLE rmv_append, rmv_read;
DROP TABLE mv_own, mv_own_join, mv_own_in, mv_join, mv_in, mv_source, mv_refresh;
DROP TABLE a, o, a_refresh, dst;

-- Two `IN` subqueries that differ only in the alias have different filters: https://github.com/ClickHouse/ClickHouse/issues/148205
CREATE TABLE src (n UInt64) ENGINE = Memory;
CREATE TABLE lookup (n UInt64) ENGINE = MergeTree ORDER BY n;
CREATE TABLE lookup_remote AS lookup ENGINE = Distributed(test_shard_localhost, currentDatabase(), lookup);
CREATE TABLE dst (name String, n UInt64) ENGINE = Memory;
INSERT INTO lookup VALUES (1), (2), (3);

CREATE MATERIALIZED VIEW mv_t_u TO dst AS SELECT 'IN t OR IN u' AS name, n FROM src WHERE n IN (SELECT n FROM src AS t) OR n IN (SELECT n FROM src AS u)
    SETTINGS additional_table_filters = {'t': 'n = 1', 'u': 'n > 1'};
CREATE MATERIALIZED VIEW mv_u_t TO dst AS SELECT 'IN u OR IN t' AS name, n FROM src WHERE n IN (SELECT n FROM src AS u) OR n IN (SELECT n FROM src AS t)
    SETTINGS additional_table_filters = {'t': 'n = 1', 'u': 'n > 1'};
CREATE MATERIALIZED VIEW mv_join_remote TO dst AS SELECT 'IN t OR IN u, joined with a remote table' AS name, s.n AS n FROM src AS s JOIN lookup_remote AS r ON s.n = r.n
    WHERE s.n IN (SELECT n FROM lookup AS t) OR s.n IN (SELECT n FROM lookup AS u)
    SETTINGS additional_table_filters = {'t': 'n = 1', 'u': 'n = 2'};

SELECT 'local insert';
INSERT INTO src VALUES (1), (2), (3);
SELECT name, arraySort(groupArray(n)) FROM dst GROUP BY name ORDER BY name;
TRUNCATE TABLE dst;

SELECT 'insert from another server';
INSERT INTO FUNCTION remote('127.0.0.2', currentDatabase(), src) VALUES (1), (2), (3);
SELECT name, arraySort(groupArray(n)) FROM dst GROUP BY name ORDER BY name;

SET additional_table_filters = {'t': 'n = 1', 'u': 'n > 1'};

SELECT 'RETURNING';
INSERT INTO src RETURNING (SELECT arraySort(groupArray(n)) FROM src WHERE n IN (SELECT n FROM lookup AS t) OR n IN (SELECT n FROM lookup AS u)) VALUES (1), (2), (3);
INSERT INTO src RETURNING (SELECT arraySort(groupArray(n)) FROM src WHERE n IN (SELECT n FROM lookup AS u) OR n IN (SELECT n FROM lookup AS t)) VALUES (1), (2), (3);

SELECT 'GLOBAL IN over a remote table';
SELECT DISTINCT n, n GLOBAL IN (SELECT n FROM lookup AS t), n GLOBAL IN (SELECT n FROM lookup AS u) FROM remote('127.0.0.{1,2}', currentDatabase(), lookup) ORDER BY n;
SELECT DISTINCT n, n GLOBAL IN (SELECT n FROM lookup AS u), n GLOBAL IN (SELECT n FROM lookup AS t) FROM remote('127.0.0.{1,2}', currentDatabase(), lookup) ORDER BY n;

SELECT 'IN inside GLOBAL JOIN with a remote table';
SELECT arraySort(groupUniqArray(n)) FROM remote('127.0.0.{1,2}', currentDatabase(), lookup)
GLOBAL JOIN (SELECT n FROM lookup WHERE n IN (SELECT n FROM lookup AS t) OR n IN (SELECT n FROM lookup AS u)) AS j USING (n);

SELECT 'IN inside a materialized CTE that is read twice, with a remote table';
WITH cte AS MATERIALIZED (SELECT n FROM lookup WHERE n IN (SELECT n FROM lookup AS t) OR n IN (SELECT n FROM lookup AS u))
SELECT arraySort(groupUniqArray(n)) FROM remote('127.0.0.{1,2}', currentDatabase(), lookup) GLOBAL JOIN cte AS c1 USING (n) GLOBAL JOIN cte AS c2 USING (n)
SETTINGS enable_materialized_cte = 1, additional_table_filters = {'t': 'n = 1', 'u': 'n = 2'};
WITH cte AS MATERIALIZED (SELECT n FROM lookup WHERE n IN (SELECT n FROM lookup AS u) OR n IN (SELECT n FROM lookup AS t))
SELECT arraySort(groupUniqArray(n)) FROM remote('127.0.0.{1,2}', currentDatabase(), lookup) GLOBAL JOIN cte AS c1 USING (n) GLOBAL JOIN cte AS c2 USING (n)
SETTINGS enable_materialized_cte = 1, additional_table_filters = {'t': 'n = 1', 'u': 'n = 2'};

DROP TABLE mv_t_u, mv_u_t, mv_join_remote;
DROP TABLE src, lookup, lookup_remote, dst;
