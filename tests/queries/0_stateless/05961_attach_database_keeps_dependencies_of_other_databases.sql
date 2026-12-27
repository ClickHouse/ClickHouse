-- Tags: no-replicated-database
-- Tag no-replicated-database: the test detaches and attaches its own Atomic databases

DROP DATABASE IF EXISTS {CLICKHOUSE_DATABASE_1:Identifier};
DROP DATABASE IF EXISTS {CLICKHOUSE_DATABASE_2:Identifier};
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Atomic;
CREATE DATABASE {CLICKHOUSE_DATABASE_2:Identifier} ENGINE = Atomic;

CREATE DICTIONARY {CLICKHOUSE_DATABASE_2:Identifier}.x (k UInt64, v String) PRIMARY KEY k SOURCE(NULL()) LAYOUT(FLAT()) LIFETIME(0);

-- `p` reads `x`, and `y` reads `p`, from the other database.
USE {CLICKHOUSE_DATABASE_2:Identifier};
CREATE DICTIONARY {CLICKHOUSE_DATABASE_1:Identifier}.p (k UInt64, v String) PRIMARY KEY k SOURCE(CLICKHOUSE(DB currentDatabase() TABLE 'x')) LAYOUT(FLAT()) LIFETIME(0);
USE {CLICKHOUSE_DATABASE_1:Identifier};
CREATE DICTIONARY {CLICKHOUSE_DATABASE_2:Identifier}.y (k UInt64, v String) PRIMARY KEY k SOURCE(CLICKHOUSE(DB currentDatabase() TABLE 'p')) LAYOUT(FLAT()) LIFETIME(0);

USE {CLICKHOUSE_DATABASE_2:Identifier};
SELECT loading_dependent_table FROM system.tables WHERE database = currentDatabase() AND name = 'x';

-- Attaching the database of `y` must not forget that `p` reads `x`.
DETACH DATABASE {CLICKHOUSE_DATABASE_2:Identifier};
ATTACH DATABASE {CLICKHOUSE_DATABASE_2:Identifier};

SELECT loading_dependent_table FROM system.tables WHERE database = currentDatabase() AND name = 'x';
DROP DICTIONARY {CLICKHOUSE_DATABASE_2:Identifier}.x; -- { serverError HAVE_DEPENDENT_OBJECTS }
-- After the exchange `x` would read `p`, which reads `x`.
EXCHANGE DICTIONARIES {CLICKHOUSE_DATABASE_2:Identifier}.x AND {CLICKHOUSE_DATABASE_2:Identifier}.y; -- { serverError INFINITE_LOOP }

DROP DICTIONARY {CLICKHOUSE_DATABASE_2:Identifier}.y;
DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
DROP DATABASE {CLICKHOUSE_DATABASE_2:Identifier};
