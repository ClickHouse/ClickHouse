-- A lookup in an `IP_TRIE` or polygon dictionary finds the stored key that contains a value, not the equal one,
-- so a JOIN reads the dictionary as a table. https://github.com/ClickHouse/ClickHouse/issues/147622

SET join_algorithm = 'direct,hash';
SET join_use_nulls = 0;

DROP TABLE IF EXISTS alias_ip;
DROP DICTIONARY IF EXISTS dict_ip;
DROP DICTIONARY IF EXISTS dict_string;
DROP DICTIONARY IF EXISTS dict_polygon;
DROP TABLE IF EXISTS prefixes;
DROP TABLE IF EXISTS addresses;
DROP TABLE IF EXISTS polygons;
DROP TABLE IF EXISTS shapes;

CREATE TABLE prefixes (prefix String, asn UInt32) ENGINE = MergeTree ORDER BY prefix;
INSERT INTO prefixes VALUES ('10.0.0.0/8', 100), ('10.1.0.0/16', 200);

CREATE DICTIONARY dict_ip (prefix String, asn UInt32 DEFAULT 0)
PRIMARY KEY prefix SOURCE(CLICKHOUSE(DB currentDatabase() TABLE 'prefixes')) LAYOUT(IP_TRIE()) LIFETIME(0);

-- The dictionary has a prefix for the address `10.1.2.3`, but no equal key.
CREATE TABLE addresses (prefix String) ENGINE = Memory;
INSERT INTO addresses VALUES ('10.0.0.0/8'), ('10.1.0.0/16'), ('10.1.2.3'), ('192.168.0.0/16');

SELECT 'IP_TRIE';
SELECT dictGet('dict_ip', 'asn', toIPv4('10.1.2.3'));
SELECT 'INNER', a.prefix, d.asn FROM addresses AS a INNER JOIN dict_ip AS d ON a.prefix = d.prefix ORDER BY ALL;
SELECT 'LEFT', a.prefix, d.asn FROM addresses AS a LEFT JOIN dict_ip AS d ON a.prefix = d.prefix ORDER BY ALL;
SELECT 'LEFT ANY', a.prefix, d.asn FROM addresses AS a LEFT ANY JOIN dict_ip AS d ON a.prefix = d.prefix ORDER BY ALL;
SELECT 'LEFT SEMI', a.prefix, d.asn FROM addresses AS a LEFT SEMI JOIN dict_ip AS d ON a.prefix = d.prefix ORDER BY ALL;
SELECT 'LEFT ANTI', a.prefix FROM addresses AS a LEFT ANTI JOIN dict_ip AS d ON a.prefix = d.prefix ORDER BY ALL;
SELECT 'USING', prefix, d.asn FROM addresses AS a INNER JOIN dict_ip AS d USING (prefix) ORDER BY ALL;
SELECT 'dictionary()', a.prefix, d.asn FROM addresses AS a INNER JOIN dictionary('dict_ip') AS d ON a.prefix = d.prefix ORDER BY ALL;
CREATE TABLE alias_ip ENGINE = Alias('dict_ip');
SELECT 'Alias', a.prefix, d.asn FROM addresses AS a INNER JOIN alias_ip AS d ON a.prefix = d.prefix ORDER BY ALL;
SELECT a.prefix, d.asn FROM addresses AS a INNER JOIN dict_ip AS d ON a.prefix = d.prefix SETTINGS join_algorithm = 'direct'; -- { serverError NOT_IMPLEMENTED }

SELECT 'POLYGON';
CREATE TABLE polygons (key Array(Array(Array(Tuple(Float64, Float64)))), name String) ENGINE = MergeTree ORDER BY name;
INSERT INTO polygons VALUES ([[[(0, 0), (0, 3), (3, 3), (3, 0)]]], 'square');

CREATE DICTIONARY dict_polygon (key Array(Array(Array(Tuple(Float64, Float64)))), name String)
PRIMARY KEY key SOURCE(CLICKHOUSE(DB currentDatabase() TABLE 'polygons')) LAYOUT(POLYGON(STORE_POLYGON_KEY_COLUMN 1)) LIFETIME(0);

-- The second polygon lies inside the stored one.
CREATE TABLE shapes (id UInt8, key Array(Array(Array(Tuple(Float64, Float64))))) ENGINE = Memory;
INSERT INTO shapes VALUES (1, [[[(0, 0), (0, 3), (3, 3), (3, 0)]]]), (2, [[[(1, 1), (1, 2), (2, 2), (2, 1)]]]);

SELECT dictGet('dict_polygon', 'name', (1., 1.));
SELECT s.id, d.name FROM shapes AS s LEFT JOIN dict_polygon AS d ON s.key = d.key ORDER BY ALL;

SELECT 'A String key that is looked up by equality still uses the direct JOIN';
CREATE DICTIONARY dict_string (prefix String, asn UInt32 DEFAULT 0)
PRIMARY KEY prefix SOURCE(CLICKHOUSE(DB currentDatabase() TABLE 'prefixes')) LAYOUT(COMPLEX_KEY_HASHED()) LIFETIME(0);

SELECT count() FROM (EXPLAIN actions = 1 SELECT a.prefix, d.asn FROM addresses AS a LEFT JOIN dict_string AS d ON a.prefix = d.prefix SETTINGS enable_parallel_replicas = 0)
WHERE explain LIKE '%Algorithm: DirectKeyValueJoin%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT a.prefix, d.asn FROM addresses AS a LEFT JOIN dict_ip AS d ON a.prefix = d.prefix SETTINGS enable_parallel_replicas = 0)
WHERE explain LIKE '%Algorithm: DirectKeyValueJoin%';

DROP TABLE alias_ip;
DROP DICTIONARY dict_ip;
DROP DICTIONARY dict_string;
DROP DICTIONARY dict_polygon;
DROP TABLE prefixes;
DROP TABLE addresses;
DROP TABLE polygons;
DROP TABLE shapes;
