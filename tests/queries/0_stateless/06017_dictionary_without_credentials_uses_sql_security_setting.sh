#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `access_control_improvements.dictionaries_without_credentials_use_sql_security`: a dictionary with the ClickHouse source
# and without `user` and `password` that is created without the SQL SECURITY clause gets the creator as its definer.
# Without the setting it reads the source of this server as the `default` user, who has to pass the authentication.

dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "${dir}"
mkdir -p "${dir}"
trap 'rm -rf "${dir}"' EXIT

echo "<clickhouse>
    <backups><allowed_path>${dir}/backups/</allowed_path></backups>
</clickhouse>" > "${dir}/disabled.xml"

echo "<clickhouse>
    <backups><allowed_path>${dir}/backups/</allowed_path></backups>
    <access_control_improvements>
        <dictionaries_without_credentials_use_sql_security>true</dictionaries_without_credentials_use_sql_security>
    </access_control_improvements>
</clickhouse>" > "${dir}/enabled.xml"

disabled=(--config-file "${dir}/disabled.xml" --path "${dir}/data")
enabled=(--config-file "${dir}/enabled.xml" --path "${dir}/data")

definition="(k UInt64, v String) PRIMARY KEY k SOURCE(CLICKHOUSE(QUERY 'SELECT 1 AS k, ''user: '' || currentUser() AS v')) LAYOUT(DIRECT())"

show()
{
    echo "
        SELECT '$1', 'definer: ' || definer, extractAll(create_table_query, 'DEFINER = [a-z_]+|SQL SECURITY [A-Z]+')
        FROM system.tables WHERE database = currentDatabase() AND name = '$1';
        SELECT dictGet('$1', 'v', toUInt64(1));"
}

echo "-- disabled: no clause"
${CLICKHOUSE_LOCAL} "${disabled[@]}" --query "CREATE DICTIONARY d_before ${definition}; $(show d_before)"

echo "-- enabled: a dictionary created before is unchanged"
${CLICKHOUSE_LOCAL} "${enabled[@]}" --query "$(show d_before)"

echo "-- enabled: the creator is the definer"
${CLICKHOUSE_LOCAL} "${enabled[@]}" --query "CREATE DICTIONARY d_after ${definition}; $(show d_after)"

echo "-- enabled: an explicit clause is kept"
${CLICKHOUSE_LOCAL} "${enabled[@]}" --query "CREATE DICTIONARY d_none ${definition} SQL SECURITY NONE; $(show d_none)"

echo "-- enabled: a source with credentials authenticates"
${CLICKHOUSE_LOCAL} "${enabled[@]}" --query "
    CREATE DICTIONARY d_user (k UInt64, v String) PRIMARY KEY k
    SOURCE(CLICKHOUSE(USER 'default' QUERY 'SELECT 1 AS k, ''user: '' || currentUser() AS v')) LAYOUT(DIRECT());
    $(show d_user)"

echo "-- enabled: another source has no clause"
${CLICKHOUSE_LOCAL} "${enabled[@]}" --query "
    CREATE DICTIONARY d_null (k UInt64, v String) PRIMARY KEY k SOURCE(NULL()) LAYOUT(FLAT()) LIFETIME(0);
    SELECT count() FROM system.tables WHERE database = currentDatabase() AND name = 'd_null' AND create_table_query LIKE '%SQL SECURITY%';"

echo "-- enabled: a source that is another server authenticates there, so it has no clause"
${CLICKHOUSE_LOCAL} "${enabled[@]}" --query "
    CREATE DICTIONARY d_remote (k UInt64, v String) PRIMARY KEY k
    SOURCE(CLICKHOUSE(HOST 'localhost' PORT 1 QUERY 'SELECT 1 AS k, ''x'' AS v')) LAYOUT(DIRECT());
    SELECT count() FROM system.tables WHERE database = currentDatabase() AND name = 'd_remote' AND create_table_query LIKE '%SQL SECURITY%';"

echo "-- enabled: RESTORE creates the dictionary again, so the user who restores it is the definer"
${CLICKHOUSE_LOCAL} "${disabled[@]}" --query "BACKUP DICTIONARY d_before TO File('${dir}/backups/1') FORMAT Null"
${CLICKHOUSE_LOCAL} "${enabled[@]}" --query "
    RESTORE DICTIONARY d_before AS d_restored FROM File('${dir}/backups/1') FORMAT Null;
    $(show d_restored)"

echo "-- enabled: RESTORE into an existing dictionary accepts only the clause that it writes itself"
${CLICKHOUSE_LOCAL} "${enabled[@]}" --query "
    RESTORE DICTIONARY d_before AS d_restored FROM File('${dir}/backups/1') FORMAT Null;
    SELECT 'the same user restores again';"
${CLICKHOUSE_LOCAL} "${enabled[@]}" --query "RESTORE DICTIONARY d_before AS d_none FROM File('${dir}/backups/1') FORMAT Null" 2>&1 \
    | grep -o -m1 "CANNOT_RESTORE_TABLE" | sed 's/^/a dictionary with SQL SECURITY NONE: /'
${CLICKHOUSE_LOCAL} "${enabled[@]}" --query "
    CREATE USER other_definer;
    CREATE DICTIONARY d_other ${definition} DEFINER = other_definer SQL SECURITY DEFINER;"
${CLICKHOUSE_LOCAL} "${enabled[@]}" --query "RESTORE DICTIONARY d_before AS d_other FROM File('${dir}/backups/1') FORMAT Null" 2>&1 \
    | grep -o -m1 "CANNOT_RESTORE_TABLE" | sed 's/^/a dictionary with another definer: /'
${CLICKHOUSE_LOCAL} "${enabled[@]}" --query "
    RESTORE DICTIONARY d_before AS d_other FROM File('${dir}/backups/1') SETTINGS allow_different_table_def = 1 FORMAT Null;
    $(show d_other)
    DROP DICTIONARY d_other SYNC;
    DROP USER other_definer;"

echo "-- disabled again: the definitions are loaded as they were stored"
${CLICKHOUSE_LOCAL} "${disabled[@]}" --query "$(show d_before) $(show d_after) $(show d_none)"

echo "-- enabled: the source query of a dictionary with the creator as its definer can use viewIfPermitted"
${CLICKHOUSE_LOCAL} "${enabled[@]}" --query "
    CREATE DICTIONARY d_vip (k UInt64, v String) PRIMARY KEY k
    SOURCE(CLICKHOUSE(QUERY 'SELECT * FROM viewIfPermitted(SELECT toUInt64(1) AS k, ''vip'' AS v ELSE null(''k UInt64, v String''))')) LAYOUT(DIRECT());
    SELECT dictGet('d_vip', 'v', toUInt64(1));"
