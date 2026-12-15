#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A column default, a TTL or a mutation is executed later without the user,
# so the `dictGet` grant is checked when the expression is analyzed.

username="user_${CLICKHOUSE_TEST_UNIQUE_NAME}"

${CLICKHOUSE_CLIENT} -m --query "
    DROP USER IF EXISTS ${username};
    CREATE TABLE src (id UInt64, parent UInt64, value String) ENGINE = Memory;
    INSERT INTO src VALUES (1, 0, 'secret');
    CREATE DICTIONARY d (id UInt64, parent UInt64 HIERARCHICAL, value String)
    PRIMARY KEY id
    SOURCE(CLICKHOUSE(TABLE 'src' DB '${CLICKHOUSE_DATABASE}'))
    LAYOUT(FLAT())
    LIFETIME(0);
    CREATE TABLE t (id UInt64, s String) ENGINE = MergeTree ORDER BY id;
    INSERT INTO t VALUES (1, 'visible');
    CREATE USER ${username} NOT IDENTIFIED;
    GRANT CREATE TABLE ON ${CLICKHOUSE_DATABASE}.* TO ${username};
    GRANT TABLE ENGINE ON * TO ${username};
    GRANT SELECT, ALTER UPDATE ON ${CLICKHOUSE_DATABASE}.t TO ${username};
    GRANT SELECT, INSERT ON ${CLICKHOUSE_DATABASE}.c TO ${username};
"

function as_user()
{
    echo "$1"
    local output
    output=$(${CLICKHOUSE_CLIENT} --user "${username}" --query "$1" 2>&1)
    if grep -q -E "ACCESS_DENIED|ILLEGAL_COLUMN" <<< "${output}"
    then
        grep -o -E "ACCESS_DENIED|ILLEGAL_COLUMN" <<< "${output}" | head -1
    else
        echo "${output}"
    fi
}

echo "--- no grants"
as_user "CREATE TABLE c (id UInt64, v String DEFAULT dictGetString('d', 'value', id)) ENGINE = MergeTree ORDER BY id"
as_user "CREATE TABLE c (id UInt64, v String DEFAULT dictGetStringOrDefault('d', 'value', id, '')) ENGINE = MergeTree ORDER BY id"
as_user "CREATE TABLE c (id UInt64, v UInt8 MATERIALIZED dictHas('d', id)) ENGINE = MergeTree ORDER BY id"
as_user "CREATE TABLE c (id UInt64, v UInt8 DEFAULT dictIsIn('d', id, toUInt64(1))) ENGINE = MergeTree ORDER BY id"
as_user "ALTER TABLE t UPDATE s = dictGetString('d', 'value', id) WHERE 1 SETTINGS mutations_sync = 2"
as_user "SELECT dictHas('d', number) FROM numbers(0)"
as_user "DESCRIBE (SELECT dictGetString('d', 'value', number) FROM numbers(1))"
as_user "DESCRIBE (SELECT assignCentroid([1.]::Array(Float32), 'd'))"

# A `Dynamic` argument resolves the function only at execution, and so does a name taken from a column.
echo "--- no grants, deferred resolution"
as_user "CREATE TABLE c (id UInt64, v String DEFAULT dictGetString('d', 'value', id::Dynamic)) ENGINE = MergeTree ORDER BY id"
as_user "CREATE TABLE c (id UInt64, v UInt8 DEFAULT dictHas('d', id::Dynamic)) ENGINE = MergeTree ORDER BY id"
as_user "CREATE TABLE c (id UInt64, v Array(UInt64) DEFAULT dictGetHierarchy('d', id::Dynamic)) ENGINE = MergeTree ORDER BY id"
as_user "CREATE TABLE c (id UInt64, v Array(UInt64) DEFAULT dictGetChildren('d', id::Dynamic)) ENGINE = MergeTree ORDER BY id"
as_user "DESCRIBE (SELECT dictGetString(s, 'value', id::Dynamic) FROM t)"
as_user "DESCRIBE (SELECT assignCentroid([1.]::Array(Float32), s) FROM t)"
as_user "SELECT * FROM t"

echo "--- dictGet"
${CLICKHOUSE_CLIENT} --query "GRANT dictGet ON ${CLICKHOUSE_DATABASE}.d TO ${username}"
as_user "CREATE TABLE c (id UInt64, v String DEFAULT dictGetString('d', 'value', id), h UInt8 DEFAULT dictHas('d', id::Dynamic)) ENGINE = MergeTree ORDER BY id"
as_user "INSERT INTO c (id) VALUES (1)"
as_user "SELECT * FROM c"

# A query over no rows does not need the dictionary to exist.
echo "--- missing dictionary"
${CLICKHOUSE_CLIENT} --query "SELECT dictHas('no_such_dictionary', number), dictIsIn('no_such_dictionary', number, number), dictHas('', number) FROM numbers(0)"
as_user "SELECT dictHas('no_such_dictionary', number) FROM numbers(0)"

# The error names the current database, as it does for a dictionary that exists there.
${CLICKHOUSE_CLIENT} --user "${username}" --query "SELECT dictHas('no_such_dictionary', number) FROM numbers(0)" 2>&1 \
    | grep -o -F "dictGet ON ${CLICKHOUSE_DATABASE}.no_such_dictionary" | head -1 | sed "s/${CLICKHOUSE_DATABASE}/current_database/"

# A name without a database that names no dictionary in the current database is resolved later in the default database of the server.
echo "--- missing dictionary, name without a database"
${CLICKHOUSE_CLIENT} --query "GRANT dictGet ON ${CLICKHOUSE_DATABASE}.* TO ${username}"
as_user "CREATE TABLE c2 (id UInt64, v String DEFAULT dictGetString('no_such_dictionary', 'value', id)) ENGINE = MergeTree ORDER BY id"

# A shard resolves such a name in its default database, so the grant for the dictionary there allows the query.
# The shard is reached through a cluster of the server configuration, so it runs as `default` and the denial below
# comes from the initiator: a connection of the server to itself with credentials from a query is refused when it
# authenticates as a user other than the user of the query.
echo "--- dictionary in the default database of the server"
dictionary_in_default="d_${CLICKHOUSE_TEST_UNIQUE_NAME}"
query_over_shard="SELECT dictHas('${dictionary_in_default}', toUInt64(dummy + 1)) FROM cluster('test_shard_localhost', system.one) SETTINGS prefer_localhost_replica = 0"
${CLICKHOUSE_CLIENT} -m --query "
    DROP DICTIONARY IF EXISTS default.${dictionary_in_default};
    CREATE DICTIONARY default.${dictionary_in_default} (id UInt64, value String)
    PRIMARY KEY id
    SOURCE(CLICKHOUSE(TABLE 'src' DB '${CLICKHOUSE_DATABASE}'))
    LAYOUT(FLAT())
    LIFETIME(0);
    GRANT REMOTE ON *.* TO ${username};
    GRANT SELECT ON system.one TO ${username};
"
as_user "${query_over_shard}" | tail -n 1
${CLICKHOUSE_CLIENT} --query "GRANT dictGet ON default.${dictionary_in_default} TO ${username}"
as_user "${query_over_shard}" | tail -n 1

${CLICKHOUSE_CLIENT} -m --query "
    DROP DICTIONARY default.${dictionary_in_default};
    DROP USER ${username};
"
