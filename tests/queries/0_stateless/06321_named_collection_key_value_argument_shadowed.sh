#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the fast test build has none of these table functions but `remote`

# The key of a `key = value` argument after a named collection names a key of the collection,
# not an alias or a column of the query with the same name.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

nc="${CLICKHOUSE_TEST_UNIQUE_NAME}"

function cleanup()
{
    $CLICKHOUSE_CLIENT -m -q "
        DROP TABLE IF EXISTS t_shadow;
        DROP NAMED COLLECTION IF EXISTS ${nc};
        DROP NAMED COLLECTION IF EXISTS ${nc}_remote;
    "
}

cleanup
trap cleanup EXIT

$CLICKHOUSE_CLIENT -m -q "
    CREATE TABLE t_shadow (k String, \`table\` String) ENGINE = Memory;
    INSERT INTO t_shadow VALUES ('a', 'b'), ('c', 'd');
    CREATE NAMED COLLECTION ${nc} AS k = 'v' NOT OVERRIDABLE;
    CREATE NAMED COLLECTION ${nc}_remote AS host = '127.0.0.1', port = ${CLICKHOUSE_PORT_TCP}, database = 'system';
"

# The key `k` is locked, so every table function rejects its override as soon as it reads the key `k`.
function check()
{
    local label=$1
    local query=$2
    local output
    output=$($CLICKHOUSE_CLIENT --enable_mssql 1 --enable_oracle 1 --enable_elasticsearch 1 -q "$query" 2>&1)
    if [[ "$output" == *"Override not allowed for 'k'"* ]]; then
        echo "$label: the key is read"
    else
        echo "$label: $output"
    fi
}

for f in postgresql mysql mssql oracle remote remoteSecure mongodb odbc jdbc arrowFlight bigquery elasticsearch fuzzJSON; do
    check "$f, alias" "WITH 'x' AS k SELECT * FROM $f(${nc}, k = 'w')"
    check "$f, column" "SELECT * FROM t_shadow, $f(${nc}, k = 'w')"
done
check "elasticsearch, query after the key" "WITH 'x' AS k SELECT * FROM elasticsearch(${nc}, k = 'w', query('{}'))"

# The override reaches the remote server.
$CLICKHOUSE_CLIENT -q "SELECT 'x' AS table FROM remote(${nc}_remote, table = 'one')"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM t_shadow, remote(${nc}_remote, table = 'one')"

# Without a named collection, an `identifier = value` positional argument is still an expression:
# the random seed of `fuzzJSON`, the sharding key of `remote` after a cluster name, and after an alias of a constant.
$CLICKHOUSE_CLIENT -q "WITH 1 AS x SELECT count() FROM (SELECT * FROM fuzzJSON('{\"a\": 1}', x = 1) LIMIT 2)"
$CLICKHOUSE_CLIENT -q "WITH 0 AS x SELECT count() FROM remote(test_shard_localhost, system.one, x = 0)"
$CLICKHOUSE_CLIENT -q "WITH '{\"a\": 1}' AS j, 1 AS x SELECT count() FROM (SELECT * FROM fuzzJSON(j, x = 1) LIMIT 2)"
