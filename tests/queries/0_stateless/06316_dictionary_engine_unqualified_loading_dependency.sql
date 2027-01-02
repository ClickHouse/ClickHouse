-- https://github.com/ClickHouse/ClickHouse/issues/143641
-- `ENGINE = Dictionary(d)` with an unqualified name must use the dictionary `d` of the current database: the table keeps
-- that dictionary in its definition, reads it in any current database and gets a loading dependency on it, not on `default.d`.

SET check_table_dependencies = 1, check_referential_table_dependencies = 0;

DROP TABLE IF EXISTS t_dict_engine;
DROP TABLE IF EXISTS t_dict_engine_str;
DROP DICTIONARY IF EXISTS d_dict_engine;

CREATE DICTIONARY d_dict_engine (k UInt64, v String) PRIMARY KEY k SOURCE(NULL()) LAYOUT(FLAT()) LIFETIME(0);
CREATE TABLE t_dict_engine (k UInt64, v String) ENGINE = Dictionary(d_dict_engine);
-- The name can also be a string literal.
CREATE TABLE t_dict_engine_str (k UInt64, v String) ENGINE = Dictionary('d_dict_engine');

SELECT name, replace(engine_full, currentDatabase(), 'db'), loading_dependencies_database = [currentDatabase()], loading_dependencies_table
FROM system.tables WHERE database = currentDatabase() AND name LIKE 't_dict_engine%' ORDER BY name;

SELECT loading_dependent_database = [currentDatabase(), currentDatabase()], arraySort(loading_dependent_table)
FROM system.tables WHERE database = currentDatabase() AND name = 'd_dict_engine';

-- The table reads the same dictionary in another current database.
DROP DATABASE IF EXISTS {CLICKHOUSE_DATABASE_1:Identifier};
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
USE {CLICKHOUSE_DATABASE_1:Identifier};
SELECT count() FROM {CLICKHOUSE_DATABASE:Identifier}.t_dict_engine;
USE {CLICKHOUSE_DATABASE:Identifier};
DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier};

-- The dependencies are computed again from the stored definition, as on server startup.
DETACH TABLE t_dict_engine;
ATTACH TABLE t_dict_engine;

SELECT loading_dependencies_database = [currentDatabase()], loading_dependencies_table
FROM system.tables WHERE database = currentDatabase() AND name = 't_dict_engine';

DROP TABLE t_dict_engine_str;

DROP DICTIONARY d_dict_engine; -- { serverError HAVE_DEPENDENT_OBJECTS }

SELECT count() FROM t_dict_engine;

DROP TABLE t_dict_engine;
DROP DICTIONARY d_dict_engine;
