-- Tags: need-query-parameters

-- A query parameter of type `Identifier` in the body of a view definition.
-- (The definition of an ordinary view is analyzed at `CREATE`, where such a parameter is not supported,
-- so only the materialized view and the dependency control are left here.)

CREATE TABLE {CLICKHOUSE_DATABASE:Identifier}.src (k UInt64, v String) ENGINE = MergeTree ORDER BY k;
INSERT INTO {CLICKHOUSE_DATABASE:Identifier}.src VALUES (1, 'own');

CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.src (k UInt64, v String) ENGINE = MergeTree ORDER BY k;
INSERT INTO {CLICKHOUSE_DATABASE_1:Identifier}.src VALUES (1, 'other');

USE {CLICKHOUSE_DATABASE:Identifier};

-- A view over a resolvable name must keep recording its referential dependency, so its source
-- cannot be dropped. This is the liveness control: it must stay refused after the fix.
CREATE TABLE lit (k UInt64) ENGINE = MergeTree ORDER BY k;
CREATE VIEW v_literal AS SELECT k FROM lit;
DROP TABLE lit SETTINGS check_referential_table_dependencies = 1; -- { serverError HAVE_DEPENDENT_OBJECTS }
DROP VIEW v_literal;
DROP TABLE lit SETTINGS check_referential_table_dependencies = 1;
SELECT 'literal dependency enforced, released with the view';

-- A MATERIALIZED view is not a parameterized view, so its body IS substituted at create time.
CREATE MATERIALIZED VIEW mv ENGINE = MergeTree ORDER BY v AS SELECT v FROM {CLICKHOUSE_DATABASE_1:Identifier}.src;
SELECT 'materialized body substituted', position(create_table_query, '{CLICKHOUSE_DATABASE_1') = 0
    FROM system.tables WHERE database = currentDatabase() AND name = 'mv';

DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
