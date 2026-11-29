-- Regression test: exchanging a view with its source table in another database must be rejected,
-- because the view would then select from itself.
-- Both databases are `Atomic`: tables cannot be moved into or out of a `Replicated` database.

DROP DATABASE IF EXISTS {CLICKHOUSE_DATABASE_1:Identifier};
DROP DATABASE IF EXISTS {CLICKHOUSE_DATABASE_2:Identifier};
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Atomic;
CREATE DATABASE {CLICKHOUSE_DATABASE_2:Identifier} ENGINE = Atomic;

-- The source is referenced by an unqualified name: a query parameter in the query of a view would make the view parameterized.
USE {CLICKHOUSE_DATABASE_2:Identifier};

CREATE TABLE src (id UInt64) ENGINE = Memory;
INSERT INTO src VALUES (1);
CREATE VIEW {CLICKHOUSE_DATABASE_1:Identifier}.v AS SELECT * FROM src;

EXCHANGE TABLES {CLICKHOUSE_DATABASE_1:Identifier}.v AND src; -- { serverError INFINITE_LOOP }
EXCHANGE TABLES src AND {CLICKHOUSE_DATABASE_1:Identifier}.v; -- { serverError INFINITE_LOOP }

SELECT * FROM {CLICKHOUSE_DATABASE_1:Identifier}.v;
SELECT * FROM src;

DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
DROP DATABASE {CLICKHOUSE_DATABASE_2:Identifier};
