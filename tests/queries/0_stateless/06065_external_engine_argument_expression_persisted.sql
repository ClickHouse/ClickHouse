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

-- Literals, identifiers and a subquery stay as written.
CREATE TABLE t_mysql_identifier (x UInt8) ENGINE = MySQL('127.0.0.1:3306', d, a, 'u', 'p');
CREATE TABLE t_mysql_subquery (x UInt8) ENGINE = MySQL('127.0.0.1:3306', 'd', (SELECT x FROM a), 'u', 'p');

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

-- A function of the server or of the query is evaluated too: the ATTACH below has no client headers and does not allow
-- getClientHTTPHeader.
SET allow_get_client_http_header = 1;
CREATE TABLE t_mysql_server (x UInt8) ENGINE = MySQL(concat(hostName(), ':3306'),
    toString(getServerSetting('max_connections')), concat('t', getClientHTTPHeader('X-Token')), 'u', 'p');
SELECT 'server and query values stored', engine_full = format('MySQL(\'{}:3306\', \'{}\', \'t\', \'u\', \'[HIDDEN]\')',
    hostName(), toString(getServerSetting('max_connections')))
FROM system.tables WHERE database = currentDatabase() AND name = 't_mysql_server';
DETACH TABLE t_mysql_server;
SET allow_get_client_http_header = 0;
ATTACH TABLE t_mysql_server;
SELECT 'attached', count() FROM system.tables WHERE database = currentDatabase() AND name = 't_mysql_server';

DROP TABLE t_mysql;
DROP TABLE t_postgresql;
DROP TABLE t_mongodb;
DROP TABLE t_mysql_query;
DROP TABLE t_postgresql_query;
DROP TABLE t_mysql_identifier;
DROP TABLE t_mysql_subquery;
DROP TABLE t_mysql_server;
DROP TABLE t_table_function;
DROP TABLE t_mysql_tls;
