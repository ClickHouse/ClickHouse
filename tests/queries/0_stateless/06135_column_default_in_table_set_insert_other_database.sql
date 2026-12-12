-- The unqualified table in `DEFAULT p IN keys` is qualified with the database when the table is created,
-- so an `INSERT` from another current database evaluates the default against the table of the declaring database,
-- not against a table with the same name in the current database.

DROP DATABASE IF EXISTS {CLICKHOUSE_DATABASE_1:Identifier};
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier};

CREATE TABLE keys (p UInt8) ENGINE = MergeTree ORDER BY p;
INSERT INTO keys VALUES (1);
CREATE TABLE {CLICKHOUSE_DATABASE_1:Identifier}.keys (p UInt8) ENGINE = MergeTree ORDER BY p;
INSERT INTO {CLICKHOUSE_DATABASE_1:Identifier}.keys VALUES (2);

CREATE TABLE t (p UInt8, f UInt8 DEFAULT p IN keys) ENGINE = MergeTree ORDER BY p;
ALTER TABLE t ADD COLUMN g UInt8 DEFAULT p IN keys;

USE {CLICKHOUSE_DATABASE_1:Identifier};

INSERT INTO {CLICKHOUSE_DATABASE:Identifier}.t (p) VALUES (1), (2);
INSERT INTO {CLICKHOUSE_DATABASE:Identifier}.t (p) SELECT 3;
-- The server has to parse the data: `clickhouse-client` evaluates the defaults of the omitted fields itself,
-- and it has no access to the tables of the server.
INSERT INTO {CLICKHOUSE_DATABASE:Identifier}.t SETTINGS input_format_defaults_for_omitted_fields = 1, send_table_structure_on_insert_with_inline_data = 0, async_insert = 0 FORMAT JSONEachRow {"p":1} {"p":2}

SELECT p, f, g FROM {CLICKHOUSE_DATABASE:Identifier}.t ORDER BY p, f, g;

USE {CLICKHOUSE_DATABASE:Identifier};

DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
DROP TABLE t;
DROP TABLE keys;
