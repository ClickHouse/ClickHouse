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
    CREATE TABLE t_shadow (k String, \`table\` String, user String, oid_columns String) ENGINE = Memory;
    INSERT INTO t_shadow VALUES ('a', 'b', 'c', 'd'), ('e', 'f', 'g', 'h');
    CREATE NAMED COLLECTION ${nc} AS k = 'v' NOT OVERRIDABLE;
    CREATE NAMED COLLECTION ${nc}_remote AS host = '127.0.0.1', port = ${CLICKHOUSE_PORT_TCP}, database = 'system';
"

# The key `k` is locked, so every table function rejects its override as soon as it reads the key `k`.
# A third argument replaces that error with another one that only the key read under its own name produces.
function check()
{
    local label=$1
    local query=$2
    local expected=${3:-"Override not allowed for 'k'"}
    local output
    output=$($CLICKHOUSE_CLIENT --enable_mssql 1 --enable_oracle 1 --enable_elasticsearch 1 -q "$query" 2>&1)
    if [[ "$output" == *"$expected"* ]]; then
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

# `bigquery`, `elasticsearch` and `mongodb` also read a `key = value` argument between positional ones as a named one.
both_forms="is specified both positionally and in the key = value form"
check "bigquery between positional arguments, alias" "WITH 'x' AS table SELECT * FROM bigquery('p', 'd', table = 'a', 't')" "BigQuery argument 'table' $both_forms"
check "bigquery between positional arguments, column" "SELECT * FROM t_shadow, bigquery('p', 'd', table = 'a', 't')" "BigQuery argument 'table' $both_forms"
check "elasticsearch between positional arguments, alias" "WITH 'x' AS user SELECT * FROM elasticsearch('http://127.0.0.1:1', 'i', user = 'u', 'p')" "Elasticsearch argument 'user' $both_forms"
check "elasticsearch between positional arguments, column" "SELECT * FROM t_shadow, elasticsearch('http://127.0.0.1:1', 'i', user = 'u', 'p')" "Elasticsearch argument 'user' $both_forms"
mongodb_named="a positional optional argument was given together with named 'options'/'oid_columns'"
check "mongodb between positional arguments, alias" "WITH 'x' AS oid_columns SELECT * FROM mongodb('mongodb://127.0.0.1:1/db', 'c', oid_columns = 'a', 'x UInt8')" "$mongodb_named"
check "mongodb between positional arguments, column" "SELECT * FROM t_shadow, mongodb('mongodb://127.0.0.1:1/db', 'c', oid_columns = 'a', 'x UInt8')" "$mongodb_named"

# The override reaches the remote server.
$CLICKHOUSE_CLIENT -q "SELECT 'x' AS table FROM remote(${nc}_remote, table = 'one')"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM t_shadow, remote(${nc}_remote, table = 'one')"

# Without a named collection, an `identifier = value` positional argument is still an expression:
# the random seed of `fuzzJSON`, the sharding key of `remote` after a cluster name, and after an alias of a constant.
$CLICKHOUSE_CLIENT -q "WITH 1 AS x SELECT count() FROM (SELECT * FROM fuzzJSON('{\"a\": 1}', x = 1) LIMIT 2)"
$CLICKHOUSE_CLIENT -q "WITH 0 AS x SELECT count() FROM remote(test_shard_localhost, system.one, x = 0)"
$CLICKHOUSE_CLIENT -q "WITH '{\"a\": 1}' AS j, 1 AS x SELECT count() FROM (SELECT * FROM fuzzJSON(j, x = 1) LIMIT 2)"
