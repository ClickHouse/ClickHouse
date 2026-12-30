#!/usr/bin/env bash
# Tags: no-replicated-database
# Tag no-replicated-database: a Replicated database does not allow ON CLUSTER

# the worker builds AS src with no user, so the initiator must check the source itself.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="user_${CLICKHOUSE_DATABASE}"
no_url="no_url_${CLICKHOUSE_DATABASE}"
db="${CLICKHOUSE_DATABASE}"

${CLICKHOUSE_CLIENT} -q "
    DROP USER IF EXISTS ${user};
    CREATE USER ${user};
    GRANT CREATE TABLE ON ${db}.* TO ${user};
    GRANT CLUSTER ON *.* TO ${user};
    GRANT URL ON *.* TO ${user};
    GRANT TABLE ENGINE ON MergeTree TO ${user};

    DROP USER IF EXISTS ${no_url};
    CREATE USER ${no_url};
    GRANT CREATE TABLE ON ${db}.* TO ${no_url};
    GRANT CLUSTER ON *.* TO ${no_url};

    CREATE TABLE ${db}.url_src (id UInt64) ENGINE = URL('http://user:password@127.0.0.1:1/', 'CSV');
    CREATE TABLE ${db}.plain_src (id UInt64) ENGINE = MergeTree ORDER BY id;

    GRANT SHOW COLUMNS ON ${db}.url_src TO ${user};
    GRANT SHOW COLUMNS ON ${db}.plain_src TO ${user};
    GRANT SHOW COLUMNS, INHERIT TABLE SECRETS ON ${db}.url_src TO ${no_url};
"

current=(--user "${user}" --distributed_ddl_output_mode throw)

# prints the missing privilege, or the engine of the copy. each case uses its own name
function try_copy()
{
    local name=$1 source=$2
    shift 2
    echo "-- ${name}:"
    ${CLICKHOUSE_CLIENT} "${@}" -q "CREATE TABLE ${db}.${name} ON CLUSTER test_shard_localhost AS ${source}" 2>&1 \
        | grep -oE "necessary to have the grant [A-Z ]+ ON ([A-Za-z]+|${db}\.[a-z_]+)" | head -n 1 | sed "s/${db}/db/"
    ${CLICKHOUSE_CLIENT} -q "SELECT engine FROM system.tables WHERE database = '${db}' AND name = '${name}'"
}

echo "with SHOW COLUMNS only:"
try_copy copy "${db}.url_src" "${current[@]}"
# the server checks and reads a source without a database name in the database of this query
try_copy copy_unqualified url_src "${current[@]}"
# this one holds nothing masked, so the copy needs no INHERIT TABLE SECRETS
try_copy copy_plain "${db}.plain_src" "${current[@]}"

echo "after GRANT INHERIT TABLE SECRETS:"
${CLICKHOUSE_CLIENT} -q "GRANT INHERIT TABLE SECRETS ON ${db}.url_src TO ${user}"
try_copy copy "${db}.url_src" "${current[@]}"
try_copy copy_unqualified url_src "${current[@]}"

# the engine comes with the source, so the copy needs the grant for the engine too
echo "with INHERIT TABLE SECRETS but without the grant for the engine:"
try_copy copy_no_url "${db}.url_src" --user "${no_url}" --distributed_ddl_output_mode throw

${CLICKHOUSE_CLIENT} -q "DROP USER ${user}, ${no_url}"
