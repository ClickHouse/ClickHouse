#!/usr/bin/env bash
# Tags: zookeeper, no-replicated-database
# Tag zookeeper: `ON CLUSTER` queries use the distributed DDL queue.
# Tag no-replicated-database: `CREATE ... ON CLUSTER` is not allowed for a `Replicated` database.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The hosts of `CREATE DICTIONARY ... ON CLUSTER` run the query without the user, so they can neither check
# the SQL SECURITY of the dictionary nor tell who creates it. The initiator does both before it sends the query:
# the hosts store the creator as the definer, and a clause that the creator may not use is refused.

db="${CLICKHOUSE_DATABASE}"
creator="creator_${db}"
definer="definer_${db}"
cluster="ON CLUSTER test_shard_localhost"

cleanup()
{
    ${CLICKHOUSE_CLIENT} --query "
        DROP DICTIONARY IF EXISTS ${db}.d_current_user SYNC;
        DROP DICTIONARY IF EXISTS ${db}.d_definer_alone SYNC;
        DROP DICTIONARY IF EXISTS ${db}.d_other SYNC;
        DROP DICTIONARY IF EXISTS ${db}.d_none SYNC;
        DROP USER IF EXISTS ${creator}, ${definer};
    "
}

trap cleanup EXIT
cleanup

${CLICKHOUSE_CLIENT} --query "
    CREATE TABLE ${db}.source (k UInt64, v String) ENGINE = MergeTree ORDER BY k;
    INSERT INTO ${db}.source VALUES (1, 'a');
    CREATE USER ${creator}, ${definer};
    GRANT SELECT ON ${db}.source TO ${creator}, ${definer};
    GRANT CREATE DICTIONARY, DROP DICTIONARY, dictGet ON ${db}.* TO ${creator};
    GRANT CLUSTER ON *.* TO ${creator};
"

structure="(k UInt64, who String) PRIMARY KEY k SOURCE(CLICKHOUSE(QUERY 'SELECT k, currentUser() AS who FROM ${db}.source')) LAYOUT(DIRECT())"

# Prints the error code the query failed with, or `created`.
create()
{
    local output
    output=$(${CLICKHOUSE_CLIENT} --user "${creator}" --distributed_ddl_output_mode throw \
        --query "CREATE DICTIONARY ${db}.$1 ${cluster} ${structure} $2 FORMAT Null" 2>&1)
    if [ -z "${output}" ]
    then
        echo "$1: created"
    else
        echo "$1: $(grep -o -m1 -E '\([A-Z_]+\)' <<< "${output}" | tr -d '()')"
    fi
}

# Prints the definer in the stored definition and the user who runs the query of the source.
show()
{
    ${CLICKHOUSE_CLIENT} --query "
        SELECT
            '$1',
            (SELECT replaceAll(definer, '_${db}', '') FROM system.tables WHERE database = '${db}' AND name = '$1'),
            (SELECT arrayStringConcat(extractAll(replaceAll(create_table_query, '_${db}', ''), 'DEFINER = [a-z_]+|SQL SECURITY [A-Z]+'), ' ')
                FROM system.tables WHERE database = '${db}' AND name = '$1'),
            replaceAll(dictGet('${db}.$1', 'who', toUInt64(1)), '_${db}', '')
    "
}

echo "the creator is the definer"
create d_current_user "DEFINER = CURRENT_USER SQL SECURITY DEFINER"
show d_current_user
create d_definer_alone "SQL SECURITY DEFINER"
show d_definer_alone

echo "the initiator checks the grants of the creator"
create d_other "DEFINER = ${definer} SQL SECURITY DEFINER"
create d_none "SQL SECURITY NONE"
${CLICKHOUSE_CLIENT} --query "SELECT count() FROM system.tables WHERE database = '${db}' AND name IN ('d_other', 'd_none')"

${CLICKHOUSE_CLIENT} --query "
    GRANT SET DEFINER ON ${definer} TO ${creator};
    GRANT ALLOW SQL SECURITY NONE ON *.* TO ${creator};
"
create d_other "DEFINER = ${definer} SQL SECURITY DEFINER"
show d_other
create d_none "SQL SECURITY NONE"
${CLICKHOUSE_CLIENT} --query "
    SELECT 'd_none', arrayStringConcat(extractAll(create_table_query, 'DEFINER = [a-z_]+|SQL SECURITY [A-Z]+'), ' '), dictGet('${db}.d_none', 'who', toUInt64(1))
    FROM system.tables WHERE database = '${db}' AND name = 'd_none'
"
