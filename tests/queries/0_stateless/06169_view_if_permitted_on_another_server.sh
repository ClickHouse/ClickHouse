#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# no-fasttest: interserver mode requires SSL

# The query of a materialized view keeps its rows for the readers of the view, so it cannot use `viewIfPermitted`.
# The shards of a cluster with an interserver secret run their part of that query as the user who inserts; they
# refuse the function too, also in a view of theirs that the query reads.
# So do the shards that the refresh of a refreshable materialized view writes from with a parallel distributed INSERT SELECT.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

db=${CLICKHOUSE_DATABASE}
inserter="inserter_06169_${CLICKHOUSE_DATABASE}_$RANDOM"
MSG="cannot be used in the query of a materialized view"

${CLICKHOUSE_CLIENT} --query "DROP USER IF EXISTS $inserter"
${CLICKHOUSE_CLIENT} --query "
CREATE USER $inserter NOT IDENTIFIED;
CREATE TABLE ${db}.secret_06169 (x UInt64) ENGINE = MergeTree ORDER BY x;
INSERT INTO ${db}.secret_06169 VALUES (1);
CREATE TABLE ${db}.src_06169 (x UInt64) ENGINE = MergeTree ORDER BY x;
CREATE TABLE ${db}.dst_06169 (x UInt64) ENGINE = MergeTree ORDER BY x;
CREATE VIEW ${db}.v_06169 SQL SECURITY INVOKER AS SELECT x FROM viewIfPermitted(SELECT x FROM ${db}.secret_06169 ELSE null('x UInt64'));
CREATE MATERIALIZED VIEW ${db}.mv_06169 TO ${db}.dst_06169 AS SELECT s.x AS x FROM ${db}.src_06169 AS s INNER JOIN cluster('test_cluster_interserver_secret', ${db}.v_06169) AS v ON s.x = v.x;
GRANT SELECT ON ${db}.secret_06169 TO $inserter;
GRANT SELECT ON ${db}.v_06169 TO $inserter;
GRANT SELECT, INSERT ON ${db}.src_06169 TO $inserter;
GRANT READ ON REMOTE, CREATE TEMPORARY TABLE ON *.* TO $inserter;"

echo "--- a shard refuses viewIfPermitted in its view that the query of a materialized view reads ---"
# The cluster() read of the push goes through HedgedConnections, the refresh below through MultiplexedConnections.
out=$(${CLICKHOUSE_CLIENT} --user "$inserter" --query "INSERT INTO ${db}.src_06169 SETTINGS materialized_views_ignore_errors = 0, async_insert = 0, prefer_localhost_replica = 0, use_hedged_requests = 1 VALUES (1)" 2>&1)
if [ -z "$out" ]; then echo "inserted"; else echo "$out" | grep -m1 -o "$MSG" || echo "$out"; fi
${CLICKHOUSE_CLIENT} --query "SELECT count() FROM ${db}.dst_06169"

echo "--- control: an ordinary query over the same cluster still reads the view ---"
${CLICKHOUSE_CLIENT} --user "$inserter" --query "SELECT count() FROM cluster('test_cluster_interserver_secret', ${db}.v_06169) SETTINGS prefer_localhost_replica = 0"

echo "--- so does a shard that the refresh of a refreshable materialized view reads from with a parallel INSERT SELECT ---"
${CLICKHOUSE_CLIENT} --query "
CREATE TABLE ${db}.dst_local_06169 (x UInt64) ENGINE = MergeTree ORDER BY x;
CREATE TABLE ${db}.dist_src_06169 (x UInt64) ENGINE = Distributed(test_cluster_interserver_secret, ${db}, v_06169);
CREATE TABLE ${db}.dist_dst_06169 (x UInt64) ENGINE = Distributed(test_cluster_interserver_secret, ${db}, dst_local_06169);
CREATE MATERIALIZED VIEW ${db}.rmv_06169 REFRESH EVERY 1 YEAR APPEND TO ${db}.dist_dst_06169 EMPTY AS SELECT x FROM ${db}.dist_src_06169 SETTINGS prefer_localhost_replica = 0, parallel_distributed_insert_select = 2;"
out=$(${CLICKHOUSE_CLIENT} --query "SYSTEM REFRESH VIEW ${db}.rmv_06169; SYSTEM WAIT VIEW ${db}.rmv_06169" 2>&1)
if [ -z "$out" ]; then echo "refreshed"; else echo "$out" | grep -m1 -o "$MSG" || echo "$out"; fi
${CLICKHOUSE_CLIENT} --query "SELECT count() FROM ${db}.dst_local_06169"

${CLICKHOUSE_CLIENT} --query "
DROP TABLE ${db}.rmv_06169;
DROP TABLE ${db}.dist_dst_06169;
DROP TABLE ${db}.dist_src_06169;
DROP TABLE ${db}.dst_local_06169;
DROP TABLE ${db}.mv_06169;
DROP TABLE ${db}.v_06169;
DROP TABLE ${db}.dst_06169;
DROP TABLE ${db}.src_06169;
DROP TABLE ${db}.secret_06169;
DROP USER $inserter;"
