#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A default `p IN keys` of a column missing in a part reads `keys` with the `additional_table_filters` of the reading
# query. The default is resolved in the database of its table, but the tables that a filter names without a database
# are the tables of the current database of the reading query, as when the query reads `keys` directly.

other_db="${CLICKHOUSE_DATABASE}_other"

$CLICKHOUSE_CLIENT -m -q "
    DROP DATABASE IF EXISTS ${other_db};
    CREATE DATABASE ${other_db};

    CREATE TABLE keys (p UInt8) ENGINE = MergeTree ORDER BY p;
    INSERT INTO keys VALUES (1), (2);

    -- The same name in both databases, with different rows.
    CREATE TABLE permitted (p UInt8) ENGINE = MergeTree ORDER BY p;
    INSERT INTO permitted VALUES (1);
    CREATE TABLE ${other_db}.permitted (p UInt8) ENGINE = MergeTree ORDER BY p;
    INSERT INTO ${other_db}.permitted VALUES (1), (2);

    CREATE TABLE t (p UInt8) ENGINE = MergeTree ORDER BY p;
    INSERT INTO t VALUES (1), (2), (3);
    ALTER TABLE t ADD COLUMN in_keys UInt8 DEFAULT p IN keys;
"

for filter in 'p IN permitted' 'p IN (SELECT p FROM permitted)'
do
    echo "${filter}"
    $CLICKHOUSE_CLIENT -q "SELECT sum(p IN keys), sum(in_keys) FROM t SETTINGS additional_table_filters = {'keys': '${filter}'}"
    $CLICKHOUSE_CLIENT -q "USE ${other_db}; SELECT sum(p IN ${CLICKHOUSE_DATABASE}.keys), sum(in_keys) FROM ${CLICKHOUSE_DATABASE}.t SETTINGS additional_table_filters = {'${CLICKHOUSE_DATABASE}.keys': '${filter}'}"
done

$CLICKHOUSE_CLIENT -m -q "
    DROP TABLE t;
    DROP TABLE permitted;
    DROP TABLE keys;
    DROP DATABASE ${other_db};
"
