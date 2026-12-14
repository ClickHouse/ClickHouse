#!/usr/bin/env bash
# Tags: distributed

# Verify that `optimize_intersect_by_sharding_key = 1` preserves initiator-side `SELECT`
# access checks on every branch's `Distributed` table (both table-level and column-level):
# - fails with `ACCESS_DENIED` when the user only has `SELECT` on the left table,
# - fails with `ACCESS_DENIED` when the user lacks `SELECT` on a column used in `WHERE`,
# - succeeds and localizes (`1` ReadFromRemote, `0` initiator IntersectOrExcept/Join) once
#   `SELECT` is granted on all referenced columns of both tables.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="user_${CLICKHOUSE_DATABASE}"

${CLICKHOUSE_CLIENT} --multiquery <<EOF
DROP USER IF EXISTS ${user};
DROP TABLE IF EXISTS l_dist_06188;
DROP TABLE IF EXISTS r_dist_06188;
DROP TABLE IF EXISTS l_local_06188;
DROP TABLE IF EXISTS r_local_06188;

CREATE TABLE l_local_06188 (k UInt64, lv UInt64) ENGINE = MergeTree ORDER BY k;
CREATE TABLE r_local_06188 (rk UInt64, rv UInt64) ENGINE = MergeTree ORDER BY rk;

INSERT INTO l_local_06188 SELECT number, number * 10 FROM numbers(50);
INSERT INTO r_local_06188 SELECT number, number * 20 FROM numbers(30);

CREATE TABLE l_dist_06188 AS l_local_06188
ENGINE = Distributed('test_cluster_two_shards', currentDatabase(), l_local_06188, k);
CREATE TABLE r_dist_06188 AS r_local_06188
ENGINE = Distributed('test_cluster_two_shards', currentDatabase(), r_local_06188, rk);

CREATE USER ${user} IDENTIFIED WITH no_password;
GRANT SELECT ON ${CLICKHOUSE_DATABASE}.l_dist_06188 TO ${user};
EOF

USER_SETTINGS="--user ${user} --prefer_localhost_replica=0 --serialize_query_plan=0 --optimize_intersect_by_sharding_key=1"

echo "-- denied without SELECT on right table"
${CLICKHOUSE_CLIENT} ${USER_SETTINGS} --query "
    SELECT k FROM l_dist_06188 INTERSECT SELECT rk FROM r_dist_06188
" 2>&1 | grep -q "ACCESS_DENIED" && echo "ACCESS_DENIED" || echo "UNEXPECTED_ALLOW"

${CLICKHOUSE_CLIENT} --query "GRANT SELECT(rk) ON ${CLICKHOUSE_DATABASE}.r_dist_06188 TO ${user}"

echo "-- denied without SELECT on WHERE column of right table"
${CLICKHOUSE_CLIENT} ${USER_SETTINGS} --query "
    SELECT k FROM l_dist_06188 INTERSECT SELECT rk FROM r_dist_06188 WHERE rv > 0
" 2>&1 | grep -q "ACCESS_DENIED" && echo "ACCESS_DENIED" || echo "UNEXPECTED_ALLOW"

echo "-- allowed and localized with column-level SELECT(rk) when only rk is referenced"
${CLICKHOUSE_CLIENT} ${USER_SETTINGS} --query "
    SELECT
        countIf(explain LIKE '%ReadFromRemote%'),
        countIf(explain LIKE '%IntersectOrExcept%' OR explain LIKE '%Join%')
    FROM (
        EXPLAIN SELECT k FROM l_dist_06188 INTERSECT SELECT rk FROM r_dist_06188
    )
"

${CLICKHOUSE_CLIENT} --query "GRANT SELECT ON ${CLICKHOUSE_DATABASE}.r_dist_06188 TO ${user}"

echo "-- allowed and localized after granting SELECT on right table"
${CLICKHOUSE_CLIENT} ${USER_SETTINGS} --query "
    SELECT
        countIf(explain LIKE '%ReadFromRemote%'),
        countIf(explain LIKE '%IntersectOrExcept%' OR explain LIKE '%Join%')
    FROM (
        EXPLAIN SELECT k FROM l_dist_06188 INTERSECT SELECT rk FROM r_dist_06188 WHERE rv >= 0
    )
"

${CLICKHOUSE_CLIENT} --multiquery <<EOF
DROP USER IF EXISTS ${user};
DROP TABLE IF EXISTS l_dist_06188;
DROP TABLE IF EXISTS r_dist_06188;
DROP TABLE IF EXISTS l_local_06188;
DROP TABLE IF EXISTS r_local_06188;
EOF
