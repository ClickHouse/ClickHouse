#!/usr/bin/env bash
# An insert into a Buffer checks, before buffering the rows, the write their flush makes, including the write of a view on
# the destination as the definer of the view. Rebuilding the access of the definer logs its grants at trace level, which
# must not reach the client of the insert.
# https://github.com/ClickHouse/ClickHouse/pull/131080#discussion_r4762887788

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=warning
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

owner="u_05980_owner_${CLICKHOUSE_DATABASE}"
writer="u_05980_writer_${CLICKHOUSE_DATABASE}"

${CLICKHOUSE_CLIENT} --multiquery <<EOF
DROP USER IF EXISTS ${owner}, ${writer};
CREATE TABLE src (a UInt64) ENGINE = Null;
CREATE TABLE dst (a UInt64) ENGINE = Memory;
CREATE TABLE only_the_definer_reads (a UInt64) ENGINE = Memory;
CREATE USER ${owner};
CREATE USER ${writer};
GRANT SELECT ON ${CLICKHOUSE_DATABASE}.src TO ${owner};
GRANT SELECT ON ${CLICKHOUSE_DATABASE}.only_the_definer_reads TO ${owner};
GRANT INSERT ON ${CLICKHOUSE_DATABASE}.dst TO ${owner};
CREATE MATERIALIZED VIEW mv TO dst DEFINER = ${owner} SQL SECURITY DEFINER AS SELECT a FROM src;
CREATE TABLE buf (a UInt64) ENGINE = Buffer(${CLICKHOUSE_DATABASE}, src, 1, 3600, 3600, 1000000, 1000000, 1000000000, 1000000000);
GRANT INSERT ON ${CLICKHOUSE_DATABASE}.buf TO ${writer};
GRANT INSERT ON ${CLICKHOUSE_DATABASE}.src TO ${writer};
EOF

trace_client="${CLICKHOUSE_CLIENT/--send_logs_level=warning/--send_logs_level=trace}"
output=$(${trace_client} --user "${writer}" --query "INSERT INTO buf SETTINGS async_insert = 0 VALUES (1)" 2>&1)
echo -n "query logs received:   "; if echo "${output}" | grep -q "executeQuery"; then echo "OK"; else echo "UNEXPECTED"; fi
echo -n "definer grants hidden: "; if echo "${output}" | grep -q "only_the_definer_reads"; then echo "UNEXPECTED"; else echo "OK"; fi
echo -n "buffered:              "
${CLICKHOUSE_CLIENT} --query "SELECT total_rows FROM system.tables WHERE database = currentDatabase() AND name = 'buf'"
${CLICKHOUSE_CLIENT} --query "OPTIMIZE TABLE buf"
echo -n "written by the view:   "; ${CLICKHOUSE_CLIENT} --query "SELECT count() FROM dst"

${CLICKHOUSE_CLIENT} --query "DROP TABLE mv"
${CLICKHOUSE_CLIENT} --query "DROP USER ${owner}, ${writer}"
