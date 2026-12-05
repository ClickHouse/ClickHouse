#!/usr/bin/env bash
# Tags: distributed

# Verify that `optimize_global_in_by_sharding_key = 1` does not bypass initiator-side `SELECT`
# access checks on the right-hand `Distributed` table for either accepted operand form:
#   - direct single-column table operand (`k GLOBAL IN r_dist`)
#   - subquery operand (`k GLOBAL IN (SELECT rk FROM r_dist)`)
# Both must fail with `ACCESS_DENIED` when the user only has `SELECT` on the left table, and
# both must succeed (localized, without hitting `max_rows_to_transfer`) once `SELECT` is granted
# on the right table.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="user_${CLICKHOUSE_DATABASE}"

${CLICKHOUSE_CLIENT} --multiquery <<EOF
DROP USER IF EXISTS ${user};
DROP TABLE IF EXISTS l_dist_05997;
DROP TABLE IF EXISTS r_dist_05997;
DROP TABLE IF EXISTS l_local_05997;
DROP TABLE IF EXISTS r_local_05997;

CREATE TABLE l_local_05997 (k UInt64, lv UInt64) ENGINE = MergeTree ORDER BY k;
CREATE TABLE r_local_05997 (rk UInt64) ENGINE = MergeTree ORDER BY rk;

INSERT INTO l_local_05997 SELECT number, number * 10 FROM numbers(200);
INSERT INTO r_local_05997 SELECT number FROM numbers(150);

CREATE TABLE l_dist_05997 AS l_local_05997
ENGINE = Distributed('test_cluster_two_shards', currentDatabase(), l_local_05997, k);
CREATE TABLE r_dist_05997 AS r_local_05997
ENGINE = Distributed('test_cluster_two_shards', currentDatabase(), r_local_05997, rk);

CREATE USER ${user} IDENTIFIED WITH no_password;
GRANT SELECT ON ${CLICKHOUSE_DATABASE}.l_dist_05997 TO ${user};
EOF

USER_SETTINGS="--user ${user} --prefer_localhost_replica=0 --prefer_global_in_and_join=0 --distributed_product_mode=deny --serialize_query_plan=0 --optimize_global_in_by_sharding_key=1"

echo "-- denied without SELECT on right table (direct table operand)"
${CLICKHOUSE_CLIENT} ${USER_SETTINGS} --query "
    SELECT count() FROM l_dist_05997 WHERE k GLOBAL IN r_dist_05997
" 2>&1 | grep -q "ACCESS_DENIED" && echo "ACCESS_DENIED" || echo "UNEXPECTED_ALLOW"

echo "-- denied without SELECT on right table (subquery operand)"
${CLICKHOUSE_CLIENT} ${USER_SETTINGS} --query "
    SELECT count() FROM l_dist_05997 WHERE k GLOBAL IN (SELECT rk FROM r_dist_05997)
" 2>&1 | grep -q "ACCESS_DENIED" && echo "ACCESS_DENIED" || echo "UNEXPECTED_ALLOW"

${CLICKHOUSE_CLIENT} --query "GRANT SELECT ON ${CLICKHOUSE_DATABASE}.r_dist_05997 TO ${user}"

echo "-- allowed and localized after granting SELECT on right table (direct table operand)"
${CLICKHOUSE_CLIENT} ${USER_SETTINGS} --max_rows_to_transfer=10 --query "
    SELECT count() FROM l_dist_05997 WHERE k GLOBAL IN r_dist_05997
"

echo "-- allowed and localized after granting SELECT on right table (subquery operand)"
${CLICKHOUSE_CLIENT} ${USER_SETTINGS} --max_rows_to_transfer=10 --query "
    SELECT count() FROM l_dist_05997 WHERE k GLOBAL IN (SELECT rk FROM r_dist_05997)
"

${CLICKHOUSE_CLIENT} --multiquery <<EOF
DROP USER IF EXISTS ${user};
DROP TABLE IF EXISTS l_dist_05997;
DROP TABLE IF EXISTS r_dist_05997;
DROP TABLE IF EXISTS l_local_05997;
DROP TABLE IF EXISTS r_local_05997;
EOF
