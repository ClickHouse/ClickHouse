-- Tags: no-parallel-replicas
-- Tag no-parallel-replicas: dictionary source tables are not available on parallel-replica workers.

SET short_circuit_function_evaluation = 'force_enable';

DROP DICTIONARY IF EXISTS d_v4;
DROP DICTIONARY IF EXISTS d_v6;
DROP TABLE IF EXISTS src_v4;
DROP TABLE IF EXISTS src_v6;
DROP TABLE IF EXISTS keys_v4;
DROP TABLE IF EXISTS keys_v6;

CREATE TABLE src_v4 (prefix String, cca2 String) ENGINE = TinyLog;
INSERT INTO src_v4 VALUES ('10.0.0.0/8', 'AA'), ('202.79.32.0/20', 'NP'), ('202.79.32.0/24', 'NQ');

CREATE DICTIONARY d_v4 (prefix String, cca2 String DEFAULT 'xx')
PRIMARY KEY prefix
SOURCE(CLICKHOUSE(TABLE 'src_v4'))
LAYOUT(IP_TRIE)
LIFETIME(0);

SELECT dictGet('d_v4', 'cca2', (toIPv4('202.79.32.0'), toUInt8(24)));
SELECT dictGet('d_v4', 'cca2', (materialize(toIPv4('202.79.32.0')), toUInt8(20)));
SELECT dictGet('d_v4', 'cca2', (toIPv4('202.79.32.0'), materialize(toUInt8(21))));

CREATE TABLE keys_v4 (addr IPv4, len UInt8) ENGINE = TinyLog;
INSERT INTO keys_v4 VALUES ('10.0.0.0', 8), ('202.79.32.0', 20), ('202.79.32.0', 24), ('202.79.32.0', 21), ('8.8.8.8', 32);

SELECT 'v4', addr, len, dictGet('d_v4', 'cca2', (addr, len)), dictGetOrDefault('d_v4', 'cca2', (addr, len), concat('no-', toString(len)))
FROM keys_v4
ORDER BY addr, len;

SELECT dictGet('d_v4', 'cca2', (toIPv6('::ffff:202.79.32.0'), toUInt8(24))); -- { serverError TYPE_MISMATCH }

CREATE TABLE src_v6 (prefix String, cca2 String) ENGINE = TinyLog;
INSERT INTO src_v6 VALUES ('2001:db8::/32', 'BB'), ('2001:db8:1::/48', 'CC');

CREATE DICTIONARY d_v6 (prefix String, cca2 String DEFAULT 'xx')
PRIMARY KEY prefix
SOURCE(CLICKHOUSE(TABLE 'src_v6'))
LAYOUT(IP_TRIE)
LIFETIME(0);

SELECT dictGet('d_v6', 'cca2', (toIPv6('2001:db8::'), toUInt8(32)));
SELECT dictGet('d_v6', 'cca2', (materialize(toIPv6('2001:db8:1::')), toUInt8(48)));
SELECT dictGet('d_v6', 'cca2', (toIPv6('2001:db8::'), materialize(toUInt8(33))));

CREATE TABLE keys_v6 (addr IPv6, len UInt8) ENGINE = TinyLog;
INSERT INTO keys_v6 VALUES ('2001:db8::', 32), ('2001:db8:1::', 48), ('2001:db8::', 33);

SELECT 'v6', addr, len, dictGet('d_v6', 'cca2', (addr, len)), dictGetOrDefault('d_v6', 'cca2', (addr, len), concat('no-', toString(len)))
FROM keys_v6
ORDER BY addr, len;

SELECT dictGet('d_v6', 'cca2', (toIPv4('202.79.32.0'), toUInt8(24))); -- { serverError TYPE_MISMATCH }

DROP DICTIONARY d_v4;
DROP DICTIONARY d_v6;
DROP TABLE keys_v4;
DROP TABLE keys_v6;
DROP TABLE src_v4;
DROP TABLE src_v6;
