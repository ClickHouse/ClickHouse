#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A `SELECT` analyzes dictionary functions that it does not execute, such as a column of a view or of a subquery
# that is not read. It needs the `dictGet` grant only for the functions that it executes.

username="user_${CLICKHOUSE_TEST_UNIQUE_NAME}"
dictionary="${CLICKHOUSE_DATABASE}.d"

${CLICKHOUSE_CLIENT} -m --query "
    DROP USER IF EXISTS ${username};
    CREATE TABLE src (id UInt64, value String) ENGINE = Memory;
    INSERT INTO src VALUES (1, 'secret');
    CREATE DICTIONARY d (id UInt64, value String)
    PRIMARY KEY id
    SOURCE(CLICKHOUSE(TABLE 'src' DB '${CLICKHOUSE_DATABASE}'))
    LAYOUT(FLAT())
    LIFETIME(0);
    CREATE TABLE t
    (
        id UInt64,
        x String,
        name String ALIAS dictGetString('d', 'value', id),
        has UInt8 ALIAS dictHas('d', id),
        nested String ALIAS concat(name, '!'),
        in_lambda Array(String) ALIAS arrayMap(k -> dictGetString('d', 'value', k), [id])
    )
    ENGINE = MergeTree ORDER BY id;
    INSERT INTO t (id, x) VALUES (1, 'a');
    CREATE TABLE dst (id UInt64, x String) ENGINE = MergeTree ORDER BY id;
    CREATE TABLE plain (id UInt64) ENGINE = MergeTree ORDER BY id;
    INSERT INTO plain VALUES (1);
    CREATE VIEW v AS SELECT id, dictGetString('d', 'value', id) AS name FROM plain;
    CREATE USER ${username} NOT IDENTIFIED;
    GRANT SELECT, INSERT, ALTER UPDATE ON ${CLICKHOUSE_DATABASE}.t TO ${username};
    GRANT SELECT, INSERT ON ${CLICKHOUSE_DATABASE}.dst TO ${username};
    GRANT SELECT ON ${CLICKHOUSE_DATABASE}.plain TO ${username};
    GRANT SELECT ON ${CLICKHOUSE_DATABASE}.v TO ${username};
    GRANT REMOTE, CREATE TEMPORARY TABLE ON *.* TO ${username};
    GRANT SELECT ON system.one TO ${username};
"

function as_user()
{
    echo "$1" | sed "s/${CLICKHOUSE_DATABASE}/current_database/g"
    local output
    output=$(${CLICKHOUSE_CLIENT} --user "${username}" --query "$1" 2>&1)
    if grep -q -F "ACCESS_DENIED" <<< "${output}"
    then
        echo "ACCESS_DENIED"
    else
        echo "${output}"
    fi
}

echo "--- no grants, the SELECT does not execute the function"
as_user "SELECT id FROM v"
as_user "SELECT id FROM (SELECT id, dictGetString('d', 'value', id) AS name FROM plain)"
as_user "SELECT id, x FROM t"
as_user "SELECT * FROM t"
as_user "SELECT count() FROM t WHERE id = 1"
as_user "SELECT a.id FROM t AS a INNER JOIN t AS b USING (id)"

echo "--- no grants, the SELECT executes the function"
as_user "SELECT name FROM v"
as_user "SELECT name FROM (SELECT id, dictGetString('d', 'value', id) AS name FROM plain)"
as_user "SELECT dictGetString('d', 'value', id) FROM plain"
as_user "SELECT dictGetString('d', 'value', toUInt64(1))"
as_user "SELECT name FROM t"
as_user "SELECT id FROM t WHERE has"
as_user "SELECT nested FROM t"
as_user "SELECT in_lambda FROM t"
as_user "SELECT * FROM t SETTINGS asterisk_include_alias_columns = 1"
as_user "SELECT a.id FROM t AS a INNER JOIN t AS b ON a.name = b.name"
as_user "SELECT id FROM t WHERE id IN (SELECT id FROM t WHERE has)"

# A statement that is not a `SELECT` may store the expression or execute it later without the user.
echo "--- no grants, not a SELECT"
as_user "DESCRIBE (SELECT name FROM v)"
as_user "DESCRIBE (SELECT nested FROM t)"
as_user "INSERT INTO dst SELECT id, name FROM v"
as_user "INSERT INTO dst SELECT id, name FROM t"
as_user "ALTER TABLE t UPDATE x = name WHERE 1 SETTINGS mutations_sync = 2"
as_user "ALTER TABLE t UPDATE x = 'c' WHERE has SETTINGS mutations_sync = 2"
as_user "SELECT id, x FROM t"

# A shard may execute the query as another user, so the grant is checked for every function of such a query.
echo "--- no grants, a shard executes the query"
query_over_shard="SELECT dictHas('${dictionary}', toUInt64(dummy + 1)) FROM remote('127.0.0.2', system.one) SETTINGS prefer_localhost_replica = 0"
as_user "SELECT dummy FROM remote('127.0.0.2', system.one)"
as_user "${query_over_shard}"
as_user "SELECT dummy FROM (SELECT dummy, dictHas('${dictionary}', toUInt64(dummy + 1)) AS has FROM remote('127.0.0.2', system.one))"

echo "--- dictGet"
${CLICKHOUSE_CLIENT} --query "GRANT dictGet ON ${dictionary} TO ${username}"
as_user "SELECT name FROM v"
as_user "SELECT name, has, nested, in_lambda FROM t"
as_user "${query_over_shard}"
as_user "ALTER TABLE t UPDATE x = name WHERE 1 SETTINGS mutations_sync = 2"
as_user "SELECT id, x FROM t"

${CLICKHOUSE_CLIENT} --query "DROP USER ${username}"
