#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A default `p IN keys` of a column missing in a part reads `keys` with the `additional_table_filters` of the reading
# query. The default is resolved in the database of its table, but a dictionary that a filter names without a database
# and `currentDatabase` mean the current database of the reading query, as when the query reads `keys` directly. This
# holds however the filter spells them: inside a SQL UDF, with a computed dictionary name, with an alias of
# `currentDatabase`, without parentheses, or with an alias on the expression.

other_db="${CLICKHOUSE_DATABASE}_other"
udf="is_default_database_${CLICKHOUSE_DATABASE}"

$CLICKHOUSE_CLIENT -m -q "
    DROP DATABASE IF EXISTS ${other_db};
    CREATE DATABASE ${other_db};
    DROP FUNCTION IF EXISTS ${udf};
    CREATE FUNCTION ${udf} AS p -> currentDatabase() = '${CLICKHOUSE_DATABASE}';

    -- The same name in both databases, with different values.
    CREATE DICTIONARY permitted (id UInt64, allowed UInt8 DEFAULT 1) PRIMARY KEY id SOURCE(NULL()) LAYOUT(FLAT()) LIFETIME(0);
    CREATE DICTIONARY ${other_db}.permitted (id UInt64, allowed UInt8 DEFAULT 0) PRIMARY KEY id SOURCE(NULL()) LAYOUT(FLAT()) LIFETIME(0);

    CREATE TABLE keys (p UInt64) ENGINE = MergeTree ORDER BY p;
    INSERT INTO keys VALUES (1), (2);

    CREATE TABLE t (p UInt64) ENGINE = MergeTree ORDER BY p;
    INSERT INTO t VALUES (1), (2), (3);
    ALTER TABLE t ADD COLUMN in_keys UInt8 DEFAULT p IN keys;
"

filters=(
    "dictGet('permitted', 'allowed', p)"
    "dictGet(permitted, 'allowed', p)"
    "dictGet(concat('per', 'mitted'), 'allowed', p)"
    "currentDatabase() = '${CLICKHOUSE_DATABASE}'"
    "current_schema() = '${CLICKHOUSE_DATABASE}'"
    "CURRENT_DATABASE = '${CLICKHOUSE_DATABASE}'"
    "${udf}(p)"
    "((currentDatabase() AS filter_db) = '${CLICKHOUSE_DATABASE}') AND filter_db = '${CLICKHOUSE_DATABASE}'"
)

for filter in "${filters[@]}"
do
    echo "${filter}" | sed "s/${CLICKHOUSE_DATABASE}/default/g"
    $CLICKHOUSE_CLIENT -q "SELECT sum(p IN keys), sum(in_keys) FROM t SETTINGS additional_table_filters = {'keys': \$\$${filter}\$\$}"
    $CLICKHOUSE_CLIENT -q "USE ${other_db}; SELECT sum(p IN ${CLICKHOUSE_DATABASE}.keys), sum(in_keys) FROM ${CLICKHOUSE_DATABASE}.t SETTINGS additional_table_filters = {'${CLICKHOUSE_DATABASE}.keys': \$\$${filter}\$\$}"
done

$CLICKHOUSE_CLIENT -m -q "
    DROP TABLE t;
    DROP TABLE keys;
    DROP DICTIONARY permitted;
    DROP DATABASE ${other_db};
    DROP FUNCTION ${udf};
"
