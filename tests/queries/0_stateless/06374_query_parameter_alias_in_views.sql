-- A query parameter alias is substituted at CREATE in an ordinary view or a materialized view,
-- and is rejected in a parameterized view.

SET param_col = 'revenue';

-- Ordinary view: substituted at CREATE, kept after DETACH/ATTACH.
CREATE VIEW v_top AS SELECT number AS {col:Identifier} FROM numbers(2);
CREATE VIEW v_nested AS SELECT (number AS {col:Identifier}) + 1 AS c, revenue FROM numbers(2);
SELECT * FROM v_top FORMAT TSVWithNames;
SELECT * FROM v_nested FORMAT TSVWithNames;
DETACH TABLE v_nested;
ATTACH TABLE v_nested;
SELECT * FROM v_nested FORMAT TSVWithNames;
SELECT replaceRegexpAll(create_table_query, 'VIEW \\S+ ', 'VIEW ') FROM system.tables WHERE database = currentDatabase() AND name IN ('v_top', 'v_nested') ORDER BY name;

-- Materialized view: substituted at CREATE.
CREATE TABLE src (x UInt64) ENGINE = Memory;
CREATE TABLE dst (revenue UInt64) ENGINE = Memory;
CREATE MATERIALIZED VIEW mv TO dst AS SELECT x AS {col:Identifier} FROM src;
INSERT INTO src VALUES (7);
SELECT * FROM dst FORMAT TSVWithNames;

-- Parameterized view: a parameter alias is rejected, other parameters work.
CREATE VIEW v_bad AS SELECT number AS {a:Identifier} FROM numbers(3) WHERE number < {n:UInt64}; -- { serverError NOT_IMPLEMENTED }
CREATE VIEW v_bad AS SELECT (number AS {a:Identifier}) + 1 AS c FROM numbers(3) WHERE number < {n:UInt64}; -- { serverError NOT_IMPLEMENTED }
CREATE VIEW v_bad AS SELECT number AS {col:Identifier} FROM numbers(3) WHERE number < {n:UInt64}; -- { serverError NOT_IMPLEMENTED }
CREATE VIEW v_param AS SELECT number FROM numbers(5) WHERE number < {n:UInt64};
SELECT * FROM v_param(n = 2);

-- Ordinary view with an unset parameter alias.
CREATE VIEW v_unset AS SELECT 1 AS {unset_param:Identifier}; -- { serverError UNKNOWN_QUERY_PARAMETER }

-- Ad-hoc query.
SELECT (1 AS {col:Identifier}) + 1, revenue;

DROP VIEW mv;
DROP TABLE src;
DROP TABLE dst;
DROP VIEW v_top;
DROP VIEW v_nested;
DROP VIEW v_param;
