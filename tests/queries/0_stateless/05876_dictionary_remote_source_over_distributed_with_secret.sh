#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the cluster secret requires SSL

# A remote (non-local) ClickHouse dictionary source sends its query without `initial_user`,
# and the remote server has to forward it over a cluster with a secret.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_CLIENT --query "
CREATE TABLE data (key UInt64, value String) ENGINE = MergeTree ORDER BY key;
INSERT INTO data VALUES (1, 'a');
CREATE TABLE dist AS data ENGINE = Distributed(test_cluster_interserver_secret, currentDatabase(), data);
"

# The dictionary is in `clickhouse-local`, so its source is a remote server for it: a dictionary of the server itself
# that reached the server over TCP would be refused, as a connection of the server to itself that authenticates as a
# user other than the user of the query.
$CLICKHOUSE_LOCAL --query "
CREATE DICTIONARY dict (key UInt64, value String)
PRIMARY KEY key
SOURCE(CLICKHOUSE(HOST '127.0.0.2' PORT $CLICKHOUSE_PORT_TCP DB '$CLICKHOUSE_DATABASE' TABLE 'dist'))
LAYOUT(HASHED())
LIFETIME(0);

SELECT dictGet('dict', 'value', 1::UInt64);
"
