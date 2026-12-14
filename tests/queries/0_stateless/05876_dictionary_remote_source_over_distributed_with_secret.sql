-- Tags: no-fasttest
-- no-fasttest: the cluster secret requires SSL

-- A ClickHouse dictionary source whose query is forwarded over a cluster with a secret:
-- - a remote source sends its query without `initial_user`, and the remote server has to forward it;
-- - a local source runs the query in-process and forwards it itself;
-- - a local source over a `Distributed` table without a secret, whose shards forward it over the secret.

DROP DICTIONARY IF EXISTS dict_remote;
DROP DICTIONARY IF EXISTS dict_local;
DROP DICTIONARY IF EXISTS dict_local_over_dist;
DROP TABLE IF EXISTS dist_over_dist;
DROP TABLE IF EXISTS dist;
DROP TABLE IF EXISTS data;

CREATE TABLE data (key UInt64, value String) ENGINE = MergeTree ORDER BY key;
INSERT INTO data VALUES (1, 'a');
CREATE TABLE dist AS data ENGINE = Distributed(test_cluster_interserver_secret, currentDatabase(), data);
CREATE TABLE dist_over_dist AS data ENGINE = Distributed(test_cluster_two_shards, currentDatabase(), dist);

CREATE DICTIONARY dict_remote (key UInt64, value String)
PRIMARY KEY key
SOURCE(CLICKHOUSE(HOST '127.0.0.2' PORT tcpPort() DB currentDatabase() TABLE 'dist'))
LAYOUT(HASHED())
LIFETIME(0);

CREATE DICTIONARY dict_local (key UInt64, value String)
PRIMARY KEY key
SOURCE(CLICKHOUSE(USER 'default' DB currentDatabase() TABLE 'dist'))
LAYOUT(HASHED())
LIFETIME(0);

CREATE DICTIONARY dict_local_over_dist (key UInt64, value String)
PRIMARY KEY key
SOURCE(CLICKHOUSE(USER 'default' DB currentDatabase() TABLE 'dist_over_dist'))
LAYOUT(HASHED())
LIFETIME(0);

SELECT dictGet('dict_remote', 'value', 1::UInt64);
SELECT dictGet('dict_local', 'value', 1::UInt64);
SELECT dictGet('dict_local_over_dist', 'value', 1::UInt64);

DROP DICTIONARY dict_remote;
DROP DICTIONARY dict_local;
DROP DICTIONARY dict_local_over_dist;
DROP TABLE dist_over_dist;
DROP TABLE dist;
DROP TABLE data;
