#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The body of a `SQL SECURITY DEFINER` view runs with the definer's settings plus the ones the reader changed, so a
# reader at the default and a reader who set the definer's value both read the table with the definer's value.
# A filter of the reader must not reuse the query condition cache entry written for the other one.

user="u_05999_${CLICKHOUSE_DATABASE}"

${CLICKHOUSE_CLIENT} --query "
DROP VIEW IF EXISTS v;
DROP TABLE IF EXISTS t;
DROP USER IF EXISTS ${user};
CREATE TABLE t (id UInt64, s String) ENGINE = MergeTree ORDER BY id;
INSERT INTO t VALUES (1, 'b');
CREATE USER ${user} IDENTIFIED WITH no_password SETTINGS function_locate_has_mysql_compatible_argument_order = 0;
GRANT SELECT ON ${CLICKHOUSE_DATABASE}.t TO ${user};
CREATE VIEW v DEFINER = ${user} SQL SECURITY DEFINER AS SELECT * FROM t;
"

# With plan-based parallel replicas a remote replica applies the reader's filter with the definer's settings.
${CLICKHOUSE_CLIENT} --query "SELECT count() FROM v WHERE locate(s, 'abc') = 2 SETTINGS use_query_condition_cache = 0, parallel_replicas_plan_based = 0"
${CLICKHOUSE_CLIENT} --query "SELECT count() FROM v WHERE locate(s, 'abc') = 2 SETTINGS function_locate_has_mysql_compatible_argument_order = 0, use_query_condition_cache = 1, parallel_replicas_plan_based = 0"
${CLICKHOUSE_CLIENT} --query "SELECT count() FROM v WHERE locate(s, 'abc') = 2 SETTINGS use_query_condition_cache = 1, parallel_replicas_plan_based = 0"

${CLICKHOUSE_CLIENT} --query "
DROP VIEW v SYNC;
DROP TABLE t;
DROP USER ${user};
"
