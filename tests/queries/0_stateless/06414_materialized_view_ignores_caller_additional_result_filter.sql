-- Tags: no-replicated-database
-- no-replicated-database: a refreshable view with a non-replicated target is refused on a Replicated database

-- The `additional_result_filter` of the session or of the `INSERT` is not applied to the query of a materialized view.
-- A filter in the `SETTINGS` of the view's own query still applies to it.

CREATE TABLE a1 (n UInt64) ENGINE = MergeTree ORDER BY n;
CREATE TABLE b1 (n UInt64) ENGINE = MergeTree ORDER BY n;
CREATE MATERIALIZED VIEW mv1 TO b1 AS SELECT n FROM a1;
CREATE MATERIALIZED VIEW mv1_inner ENGINE = MergeTree ORDER BY n AS SELECT n FROM a1;

CREATE TABLE a2 (n UInt64) ENGINE = MergeTree ORDER BY n;
CREATE TABLE b2 (n UInt64) ENGINE = MergeTree ORDER BY n;
CREATE MATERIALIZED VIEW mv2 TO b2 AS SELECT n FROM a2;

-- The view renames the column, so the filter names a column that its result does not have.
CREATE TABLE a3 (n UInt64) ENGINE = MergeTree ORDER BY n;
CREATE TABLE b3 (m UInt64) ENGINE = MergeTree ORDER BY m;
CREATE MATERIALIZED VIEW mv3 TO b3 AS SELECT n AS m FROM a3;

CREATE TABLE a4 (n UInt64) ENGINE = MergeTree ORDER BY n;
CREATE TABLE b4 (n UInt64) ENGINE = MergeTree ORDER BY n;
CREATE TABLE c4 (n UInt64) ENGINE = MergeTree ORDER BY n;
CREATE MATERIALIZED VIEW mv4a TO b4 AS SELECT n FROM a4;
CREATE MATERIALIZED VIEW mv4b TO c4 AS SELECT n FROM b4;

CREATE TABLE a5 (n UInt64) ENGINE = MergeTree ORDER BY n;
CREATE TABLE b5 (n UInt64) ENGINE = MergeTree ORDER BY n;
CREATE TABLE c5 (k UInt64) ENGINE = MergeTree ORDER BY k;
CREATE MATERIALIZED VIEW mv5a TO b5 AS SELECT n FROM a5;
CREATE MATERIALIZED VIEW mv5b TO c5 AS SELECT n AS k FROM b5;

-- The views' own filters.
CREATE TABLE a6 (n UInt64) ENGINE = MergeTree ORDER BY n;
CREATE TABLE b6 (n UInt64) ENGINE = MergeTree ORDER BY n;
CREATE MATERIALIZED VIEW mv6 TO b6 AS SELECT n FROM a6 SETTINGS additional_result_filter = 'n != 3';

CREATE TABLE a7 (n UInt64) ENGINE = MergeTree ORDER BY n;
CREATE TABLE b7 (m UInt64) ENGINE = MergeTree ORDER BY m;
CREATE MATERIALIZED VIEW mv7 TO b7 AS SELECT n AS m FROM a7 SETTINGS additional_result_filter = 'm != 3';

CREATE TABLE a8 (n UInt64) ENGINE = MergeTree ORDER BY n;
CREATE TABLE b8 (n UInt64) ENGINE = MergeTree ORDER BY n;
CREATE TABLE c8 (n UInt64) ENGINE = MergeTree ORDER BY n;
CREATE MATERIALIZED VIEW mv8a TO b8 AS SELECT n FROM a8;
CREATE MATERIALIZED VIEW mv8b TO c8 AS SELECT n FROM b8 SETTINGS additional_result_filter = 'n != 3';

-- A refreshable view appends to the source of a materialized view: the filter in the SETTINGS of its query is not
-- applied to the query of that materialized view. Another one reads the target of the first materialized view.
CREATE TABLE r_src (x UInt64) ENGINE = MergeTree ORDER BY x;
CREATE TABLE r_dst (x UInt64) ENGINE = MergeTree ORDER BY x;
CREATE MATERIALIZED VIEW r_mv TO r_dst AS SELECT x FROM r_src;
CREATE MATERIALIZED VIEW r_rmv REFRESH EVERY 1 YEAR APPEND TO r_src EMPTY
    AS SELECT 2 AS x SETTINGS additional_result_filter = 'x != 2';
CREATE TABLE r_read_dst (n UInt64) ENGINE = MergeTree ORDER BY n;
CREATE MATERIALIZED VIEW r_read REFRESH EVERY 1 YEAR APPEND TO r_read_dst EMPTY AS SELECT n FROM b1;

-- Without a filter, the setting stays unchanged in the query of the view.
CREATE TABLE a9 (x UInt8) ENGINE = MergeTree ORDER BY x;
CREATE TABLE b9 (x UInt8, c UInt8) ENGINE = MergeTree ORDER BY x;
CREATE MATERIALIZED VIEW mv9 TO b9 AS
    SELECT x, (SELECT changed FROM system.settings WHERE name = 'additional_result_filter') AS c FROM a9;

-- The inserter's profile pins its filter with `CONST`: the views' own filters still apply.
DROP USER IF EXISTS {CLICKHOUSE_DATABASE:Identifier};
CREATE USER {CLICKHOUSE_DATABASE:Identifier} SETTINGS additional_result_filter = 'n != 2' CONST;
CREATE TABLE a10 (n UInt64) ENGINE = MergeTree ORDER BY n;
CREATE TABLE b10 (n UInt64) ENGINE = MergeTree ORDER BY n;
CREATE TABLE b11 (m UInt64) ENGINE = MergeTree ORDER BY m;
CREATE TABLE b12 (n UInt64) ENGINE = MergeTree ORDER BY n;
CREATE TABLE c12 (n UInt64) ENGINE = MergeTree ORDER BY n;
CREATE MATERIALIZED VIEW mv10 TO b10 AS SELECT n FROM a10 SETTINGS additional_result_filter = 'n != 2';
CREATE MATERIALIZED VIEW mv11 TO b11 AS SELECT n AS m FROM a10 SETTINGS additional_result_filter = 'm != 3';
CREATE MATERIALIZED VIEW mv12a TO b12 AS SELECT n FROM a10;
CREATE MATERIALIZED VIEW mv12b TO c12 AS SELECT n FROM b12 SETTINGS additional_result_filter = 'n != 3';
GRANT SELECT, INSERT ON a10 TO {CLICKHOUSE_DATABASE:Identifier};
GRANT SELECT ON b12 TO {CLICKHOUSE_DATABASE:Identifier};
CREATE TABLE a13 (n UInt64) ENGINE = MergeTree ORDER BY n;
CREATE TABLE b13 (n UInt64) ENGINE = MergeTree ORDER BY n;
CREATE MATERIALIZED VIEW mv13 TO b13 AS SELECT n FROM a13 SETTINGS additional_result_filter = 'n != 3';
GRANT SELECT, INSERT ON a13 TO {CLICKHOUSE_DATABASE:Identifier};

INSERT INTO a9 VALUES (1);

EXECUTE AS {CLICKHOUSE_DATABASE:Identifier} INSERT INTO a10 SELECT number + 1 FROM numbers(3);
-- `CONST` without a value.
ALTER USER {CLICKHOUSE_DATABASE:Identifier} SETTINGS additional_result_filter CONST;
EXECUTE AS {CLICKHOUSE_DATABASE:Identifier} INSERT INTO a13 SELECT number + 1 FROM numbers(3);

INSERT INTO a2 SETTINGS additional_result_filter = 'n != 2' VALUES (1), (2), (3);

SET additional_result_filter = 'n != 2';
INSERT INTO a1 VALUES (1), (2), (3);
INSERT INTO a3 VALUES (1), (2), (3);
INSERT INTO a4 VALUES (1), (2), (3);
INSERT INTO a5 VALUES (1), (2), (3);
INSERT INTO a6 VALUES (1), (2), (3);
INSERT INTO a7 VALUES (1), (2), (3);
INSERT INTO a8 VALUES (1), (2), (3);
SET additional_result_filter = '';

SYSTEM REFRESH VIEW r_rmv;
SYSTEM WAIT VIEW r_rmv;
SYSTEM REFRESH VIEW r_read;
SYSTEM WAIT VIEW r_read;

SELECT 'session', groupArray(n) FROM (SELECT n FROM b1 ORDER BY n);
SELECT 'session, inner table', groupArray(n) FROM (SELECT n FROM mv1_inner ORDER BY n);
SELECT 'insert settings', groupArray(n) FROM (SELECT n FROM b2 ORDER BY n);
SELECT 'renamed', groupArray(m) FROM (SELECT m FROM b3 ORDER BY m);
SELECT 'chained', groupArray(n) FROM (SELECT n FROM b4 ORDER BY n);
SELECT 'chained', groupArray(n) FROM (SELECT n FROM c4 ORDER BY n);
SELECT 'chained renamed', groupArray(n) FROM (SELECT n FROM b5 ORDER BY n);
SELECT 'chained renamed', groupArray(k) FROM (SELECT k FROM c5 ORDER BY k);
SELECT 'own filter', groupArray(n) FROM (SELECT n FROM b6 ORDER BY n);
SELECT 'own filter renamed', groupArray(m) FROM (SELECT m FROM b7 ORDER BY m);
SELECT 'own filter in chain', groupArray(n) FROM (SELECT n FROM b8 ORDER BY n);
SELECT 'own filter in chain', groupArray(n) FROM (SELECT n FROM c8 ORDER BY n);
SELECT 'refreshable', groupArray(x) FROM (SELECT x FROM r_src ORDER BY x);
SELECT 'refreshable', groupArray(x) FROM (SELECT x FROM r_dst ORDER BY x);
SELECT 'refreshable reading', groupArray(n) FROM (SELECT n FROM r_read_dst ORDER BY n);
SELECT 'no filter', x, c FROM b9;
SELECT 'const profile source', groupArray(n) FROM (SELECT n FROM a10 ORDER BY n);
SELECT 'const profile own filter', groupArray(n) FROM (SELECT n FROM b10 ORDER BY n);
SELECT 'const profile own filter renamed', groupArray(m) FROM (SELECT m FROM b11 ORDER BY m);
SELECT 'const profile own filter in chain', groupArray(n) FROM (SELECT n FROM b12 ORDER BY n);
SELECT 'const profile own filter in chain', groupArray(n) FROM (SELECT n FROM c12 ORDER BY n);
SELECT 'const without a value own filter', groupArray(n) FROM (SELECT n FROM b13 ORDER BY n);

DROP TABLE r_read;
DROP TABLE r_rmv;
DROP TABLE mv1, mv1_inner, mv2, mv3, mv4a, mv4b, mv5a, mv5b, mv6, mv7, mv8a, mv8b, mv9, mv10, mv11, mv12a, mv12b, mv13, r_mv;
DROP TABLE a1, a2, a3, a4, a5, a6, a7, a8, a9, a10, a13, b1, b2, b3, b4, b5, b6, b7, b8, b9, b10, b11, b12, b13, c4, c5, c8, c12, r_src, r_dst, r_read_dst;
DROP USER {CLICKHOUSE_DATABASE:Identifier};
