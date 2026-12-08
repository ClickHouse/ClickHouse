-- Tags: no-fasttest, no-replicated-database
-- Tag no-fasttest: needs the MySQL, PostgreSQL and MongoDB table engines
-- Tag no-replicated-database: a Replicated database keeps the arguments as written, see 06065_external_engine_argument_expression_replicated

-- A MySQL, PostgreSQL or MongoDB table stores the value that an expression argument had at CREATE, because ATTACH and
-- a restart load the stored definition again. None of these tables connects to its server when it is created.

SET use_hive_partitioning = 1;

CREATE TABLE t_mysql (x UInt8) ENGINE = MySQL('127.0.0.1:3306', 'd', if(getSetting('use_hive_partitioning'), 'a', 'b'), 'u', concat('SEC', 'RET1'));
CREATE TABLE t_postgresql (x UInt8) ENGINE = PostgreSQL('127.0.0.1:5432', 'd', if(getSetting('use_hive_partitioning'), 'a', 'b'), 'u', concat('SEC', 'RET2'),
    sslmode = if(getSetting('use_hive_partitioning'), 'require', 'disable'));
CREATE TABLE t_mongodb (x UInt8) ENGINE = MongoDB('127.0.0.1:27017', 'd', if(getSetting('use_hive_partitioning'), 'a', 'b'), 'u', concat('SEC', 'RET3'));
CREATE TABLE t_mysql_query (x UInt8) ENGINE = MySQL('127.0.0.1:3306', 'd', query(concat('SELECT x FROM ', if(getSetting('use_hive_partitioning'), 'a', 'b'))), 'u', 'p');
CREATE TABLE t_postgresql_query (x UInt8) ENGINE = PostgreSQL('127.0.0.1:5432', 'd', query(concat('SELECT x FROM ', if(getSetting('use_hive_partitioning'), 'a', 'b'))), 'u', 'p');

-- Literals, identifiers and a subquery stay as written, and so does an expression with a function that has a value of its own on
-- each server.
CREATE TABLE t_mysql_identifier (x UInt8) ENGINE = MySQL('127.0.0.1:3306', d, a, 'u', 'p');
CREATE TABLE t_mysql_subquery (x UInt8) ENGINE = MySQL('127.0.0.1:3306', 'd', (SELECT x FROM a), 'u', 'p');
CREATE TABLE t_mysql_server_constant (x UInt8) ENGINE = MySQL(concat(hostName(), ':3306'),
    toString(getServerSetting('max_connections')), toString(getMergeTreeSetting('index_granularity')), 'u', 'p');

-- The table function path is not changed: a table created AS mysql(...) keeps its arguments as written.
CREATE TABLE t_table_function (x UInt8) AS mysql('127.0.0.1:3306', 'd', if(getSetting('use_hive_partitioning'), 'a', 'b'), 'u', 'p');

SELECT name, create_table_query FROM system.tables WHERE database = currentDatabase() ORDER BY name;

SELECT 'secrets shown', count() FROM system.tables
WHERE database = currentDatabase() AND create_table_query LIKE '%' || 'SEC' || 'RET' || '%';

-- The TLS arguments of MySQL are secrets that SHOW CREATE hides, so ATTACH checks them: it loads the stored
-- definition again, and a passphrase without a client certificate or key is rejected.
CREATE TABLE t_mysql_tls (x UInt8) ENGINE = MySQL('127.0.0.1:3306', 'd', 'a', 'u', 'p',
    ssl_cert_pem = if(getSetting('use_hive_partitioning'), 'CERT', ''), ssl_key_passphrase = 'pass');
DETACH TABLE t_mysql_tls;
SET use_hive_partitioning = 0;
ATTACH TABLE t_mysql_tls;
SELECT 'attached', count() FROM system.tables WHERE database = currentDatabase() AND name = 't_mysql_tls';

DROP TABLE t_mysql;
DROP TABLE t_postgresql;
DROP TABLE t_mongodb;
DROP TABLE t_mysql_query;
DROP TABLE t_postgresql_query;
DROP TABLE t_mysql_identifier;
DROP TABLE t_mysql_subquery;
DROP TABLE t_mysql_server_constant;
DROP TABLE t_table_function;
DROP TABLE t_mysql_tls;
