#!/usr/bin/env bash
# The shard checks `SELECT` on the columns that only `additional_table_filters` of a serialized plan read.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="u_06578_${CLICKHOUSE_DATABASE}"

$CLICKHOUSE_CLIENT -q "
DROP USER IF EXISTS $user;
CREATE USER $user;
CREATE TABLE t_merge_tree (id UInt32, s String) ENGINE = MergeTree ORDER BY id;
CREATE TABLE t_log (id UInt32, s String) ENGINE = Log;
INSERT INTO t_merge_tree VALUES (0, 'a'), (1, 'b');
INSERT INTO t_log VALUES (0, 'a'), (1, 'b');
GRANT SELECT(s) ON $CLICKHOUSE_DATABASE.t_merge_tree TO $user;
GRANT SELECT(s) ON $CLICKHOUSE_DATABASE.t_log TO $user;
"

function select_with_filter()
{
    $CLICKHOUSE_CLIENT -q "
        SELECT s FROM remote('127.0.0.1', $CLICKHOUSE_DATABASE, $1, '$user')
        SETTINGS additional_table_filters = {'$1': '$2'}, serialize_query_plan = 1, prefer_localhost_replica = 0" 2>&1 \
        | grep -o -m1 -e 'ACCESS_DENIED' -e '^[ab]$'
}

for table in t_merge_tree t_log
do
    echo "$table"
    select_with_filter "$table" "s = \\'a\\'"
    select_with_filter "$table" "id = 1"
    $CLICKHOUSE_CLIENT -q "GRANT SELECT(id) ON $CLICKHOUSE_DATABASE.$table TO $user"
    select_with_filter "$table" "id = 1"
done

$CLICKHOUSE_CLIENT -q "
DROP TABLE t_merge_tree;
DROP TABLE t_log;
DROP USER $user;
"
