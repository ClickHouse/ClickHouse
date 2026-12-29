#!/usr/bin/env bash
# Tags: no-parallel-replicas, no-replicated-database

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The scans of EXPLAIN WHATIF count for the quota of the user who runs it, also when a SQL SECURITY DEFINER view reads the table,
# as the reads of the SELECT do

definer="definer_06255_${CLICKHOUSE_DATABASE}"
caller="caller_06255_${CLICKHOUSE_DATABASE}"
quota="quota_06255_${CLICKHOUSE_DATABASE}"

${CLICKHOUSE_CLIENT} -m -q "
DROP USER IF EXISTS ${definer}, ${caller};
DROP QUOTA IF EXISTS ${quota};
CREATE TABLE t (b UInt64) ENGINE = MergeTree ORDER BY tuple()
    SETTINGS index_granularity = 100, index_granularity_bytes = '10Mi', add_minmax_index_for_numeric_columns = 0;
INSERT INTO t SELECT number FROM numbers(1000);
CREATE USER ${definer} IDENTIFIED WITH no_password SETTINGS sql_security_view_isolation = 'transparent';
GRANT SELECT ON ${CLICKHOUSE_DATABASE}.t TO ${definer};
CREATE VIEW v DEFINER = ${definer} SQL SECURITY DEFINER AS SELECT b FROM t;
CREATE USER ${caller} IDENTIFIED WITH no_password;
GRANT SELECT ON ${CLICKHOUSE_DATABASE}.t TO ${caller};
GRANT SELECT ON ${CLICKHOUSE_DATABASE}.v TO ${caller};
GRANT ALTER ADD INDEX, ALTER ADD PROJECTION ON ${CLICKHOUSE_DATABASE}.t TO ${caller};
"

for candidate in "INDEX i ON t (b) TYPE minmax GRANULARITY 1" "PROJECTION p ON t (SELECT b ORDER BY b)"; do
    ${CLICKHOUSE_CLIENT} -m -q "
    DROP QUOTA IF EXISTS ${quota};
    CREATE QUOTA ${quota} FOR INTERVAL 1 YEAR MAX read_rows = 500 TO ${caller};
    "
    ${CLICKHOUSE_CLIENT} --user "${caller}" --max_rows_to_read 0 --use_query_condition_cache 0 --enable_parallel_replicas 0 \
        --optimize_use_projections 1 --optimize_use_implicit_projections 0 --prefer_optimize_projection 0 --force_optimize_projection 0 -m -q "
    CREATE HYPOTHETICAL ${candidate};
    EXPLAIN WHATIF SELECT b FROM v WHERE b = 42;
    " 2>&1 | grep -o -m1 'QUOTA_EXCEEDED'
done

${CLICKHOUSE_CLIENT} -m -q "
DROP QUOTA ${quota};
DROP VIEW v SYNC;
DROP TABLE t;
DROP USER ${definer}, ${caller};
"
