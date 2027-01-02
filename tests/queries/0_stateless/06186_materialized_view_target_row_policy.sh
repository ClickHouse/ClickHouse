#!/usr/bin/env bash
# Tags: atomic-database
# Tag atomic-database: a refreshable materialized view without APPEND and the inner table name need an Atomic database.

# A materialized view applies the row policies of its target table to the rows it reads from it, for the user that
# reads the target: the definer of a `SQL SECURITY DEFINER` view, as for an ordinary view.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

db=${CLICKHOUSE_DATABASE}
definer="definer_06186_${db}"
invoker="invoker_06186_${db}"
rows="(1, 'alice', 'SECRET_ALICE'), (2, 'bob', 'SECRET_BOB'), (3, 'carol', 'SECRET_CAROL')"

function as_definer() { ${CLICKHOUSE_CLIENT} --user "$definer" --query "$1"; }
function as_invoker() { ${CLICKHOUSE_CLIENT} --user "$invoker" --query "$1"; }
function error_code() { "$@" 2>&1 | grep -o -m1 'Code: [0-9]*' | head -1; }

${CLICKHOUSE_CLIENT} <<EOF
DROP USER IF EXISTS $definer, $invoker;
CREATE USER $definer IDENTIFIED WITH no_password;
CREATE USER $invoker IDENTIFIED WITH no_password;

CREATE TABLE $db.target (id UInt64, owner String, secret String) ENGINE = MergeTree ORDER BY id;
INSERT INTO $db.target VALUES $rows;
CREATE TABLE $db.src (id UInt64, owner String, secret String) ENGINE = Null;
GRANT SELECT ON $db.target TO $definer;
GRANT SELECT ON $db.src TO $definer;
CREATE ROW POLICY p_target ON $db.target USING owner = 'bob' TO $definer;
CREATE MATERIALIZED VIEW $db.mv TO $db.target DEFINER = $definer SQL SECURITY DEFINER AS SELECT * FROM $db.src;
GRANT SELECT ON $db.mv TO $invoker;
EOF

echo '-- the policy applies to the definer'
as_definer "SELECT owner FROM $db.target ORDER BY owner"
echo '-- the invoker cannot read the target'
error_code as_invoker "SELECT count() FROM $db.target"
echo '-- the invoker reads the view'
as_invoker "SELECT id, owner, secret FROM $db.mv ORDER BY id"
echo '-- a column the policy needs is read and dropped'
as_invoker "SELECT * FROM $db.mv FORMAT TSVWithNames"
as_invoker "SELECT secret FROM $db.mv"
echo '-- trivial count'
as_invoker "SELECT count() FROM $db.mv SETTINGS optimize_trivial_count_query = 1"
echo '-- trivial limit'
as_invoker "SELECT secret FROM $db.mv LIMIT 1"
echo '-- PREWHERE'
as_invoker "SELECT secret FROM $db.mv PREWHERE secret != ''"
echo '-- the view as a Merge child'
${CLICKHOUSE_CLIENT} --query "SELECT id FROM merge(currentDatabase(), '^mv\$') ORDER BY id"

echo '-- the policies of the view and of its target'
${CLICKHOUSE_CLIENT} --query "CREATE ROW POLICY p_mv ON $db.mv USING id != 2 TO $invoker"
as_invoker "SELECT count() FROM $db.mv"
${CLICKHOUSE_CLIENT} --query "DROP ROW POLICY p_mv ON $db.mv"

echo '-- SQL SECURITY NONE reads the target with no user'
${CLICKHOUSE_CLIENT} --query "CREATE MATERIALIZED VIEW $db.mv_none TO $db.target SQL SECURITY NONE AS SELECT * FROM $db.src"
# With query-based parallel replicas, statistics pruning of the target fails this read with ACCESS_DENIED.
${CLICKHOUSE_CLIENT} --query "SELECT count() FROM $db.mv_none SETTINGS use_statistics_for_part_pruning = 0"

echo '-- a view without DEFINER and SQL SECURITY, and a policy for all users'
${CLICKHOUSE_CLIENT} <<EOF
CREATE TABLE $db.t2 (id UInt64, secret String) ENGINE = MergeTree ORDER BY id;
INSERT INTO $db.t2 VALUES (1, 'mv-public'), (2, 'mv-hidden');
CREATE TABLE $db.src2 (id UInt64, secret String) ENGINE = Null;
CREATE ROW POLICY p_t2 ON $db.t2 FOR SELECT USING id != 2 TO ALL;
EOF
${CLICKHOUSE_CLIENT} --default_materialized_view_sql_security=DEFINER \
    --query "CREATE MATERIALIZED VIEW $db.mv2 TO $db.t2 AS SELECT id, secret FROM $db.src2"
${CLICKHOUSE_CLIENT} --query "SELECT id, secret FROM $db.mv2 ORDER BY id"
echo '-- a refreshable view that reads it'
${CLICKHOUSE_CLIENT} <<EOF
CREATE TABLE $db.sink (id UInt64) ENGINE = MergeTree ORDER BY id;
CREATE MATERIALIZED VIEW $db.rmv_read REFRESH EVERY 1 YEAR APPEND TO $db.sink EMPTY AS SELECT id FROM $db.mv2;
SYSTEM REFRESH VIEW $db.rmv_read;
SYSTEM WAIT VIEW $db.rmv_read;
SELECT id FROM $db.sink ORDER BY id;
EOF

echo '-- a refreshable view without APPEND'
${CLICKHOUSE_CLIENT} <<EOF
CREATE TABLE $db.t5 (id UInt64, owner String) ENGINE = MergeTree ORDER BY id;
CREATE MATERIALIZED VIEW $db.rmv REFRESH EVERY 1 YEAR TO $db.t5 EMPTY
    AS SELECT number AS id, if(number = 1, 'bob', 'alice') AS owner FROM numbers(3);
SYSTEM REFRESH VIEW $db.rmv;
SYSTEM WAIT VIEW $db.rmv;
CREATE ROW POLICY p_t5 ON $db.t5 USING owner = 'bob' TO CURRENT_USER;
SELECT id FROM $db.rmv ORDER BY id;
DROP ROW POLICY p_t5 ON $db.t5;
EOF

echo '-- a target that processes the query remotely'
${CLICKHOUSE_CLIENT} <<EOF
CREATE TABLE $db.t_leaf (x UInt64) ENGINE = MergeTree ORDER BY x;
INSERT INTO $db.t_leaf SELECT number FROM numbers(10);
CREATE TABLE $db.t_dist (x UInt64) ENGINE = Distributed(test_shard_localhost, currentDatabase(), t_leaf);
CREATE TABLE $db.src3 (x UInt64) ENGINE = Null;
CREATE MATERIALIZED VIEW $db.mv_dist TO $db.t_dist AS SELECT x FROM $db.src3;
CREATE ROW POLICY p_dist ON $db.t_dist USING x < 5 TO CURRENT_USER;
EOF
error_code ${CLICKHOUSE_CLIENT} --query "SELECT count() FROM $db.mv_dist"
${CLICKHOUSE_CLIENT} --query "DROP ROW POLICY p_dist ON $db.t_dist"

echo '-- a policy with an IN subquery'
${CLICKHOUSE_CLIENT} <<EOF
CREATE TABLE $db.allowed (owner String) ENGINE = MergeTree ORDER BY owner;
INSERT INTO $db.allowed VALUES ('bob');
CREATE TABLE $db.t4 (id UInt64, owner String, secret String) ENGINE = MergeTree ORDER BY id;
INSERT INTO $db.t4 VALUES $rows;
GRANT SELECT ON $db.t4 TO $definer;
GRANT SELECT ON $db.allowed TO $definer;
CREATE ROW POLICY p_sub ON $db.t4 USING owner IN (SELECT owner FROM $db.allowed) TO $definer;
CREATE MATERIALIZED VIEW $db.mv4 TO $db.t4 DEFINER = $definer SQL SECURITY DEFINER AS SELECT * FROM $db.src;
GRANT SELECT ON $db.mv4 TO $invoker;
EOF
as_invoker "SELECT id FROM $db.mv4 ORDER BY id"

echo '-- parallel replicas, read only by the replicas'
for plan_based in 0 1; do
    as_invoker "SELECT count() FROM $db.mv SETTINGS enable_parallel_replicas = 1, automatic_parallel_replicas_mode = 0,
        parallel_replicas_plan_based = $plan_based, parallel_replicas_local_plan = 0, max_parallel_replicas = 3,
        cluster_for_parallel_replicas = 'test_cluster_one_shard_three_replicas_localhost',
        parallel_replicas_for_non_replicated_merge_tree = 1, parallel_replicas_allow_materialized_views = 1,
        log_comment = '06186_parallel_replicas_$plan_based'"
done
${CLICKHOUSE_CLIENT} --query "SYSTEM FLUSH LOGS query_log"
${CLICKHOUSE_CLIENT} --query "SELECT log_comment, ProfileEvents['ParallelReplicasUsedCount'] > 0 FROM system.query_log
    WHERE event_date >= yesterday() AND current_database = currentDatabase() AND log_comment LIKE '06186_parallel_replicas_%'
    AND type = 'QueryFinish' AND is_initial_query ORDER BY log_comment SETTINGS enable_parallel_replicas = 0"

echo '-- a policy on an ALIAS column'
${CLICKHOUSE_CLIENT} <<EOF
CREATE TABLE $db.t6 (id UInt64, owner String, ow String ALIAS upper(owner)) ENGINE = MergeTree ORDER BY id;
INSERT INTO $db.t6 VALUES (1, 'alice'), (2, 'bob'), (3, 'carol');
CREATE TABLE $db.src6 (id UInt64, owner String) ENGINE = Null;
GRANT SELECT ON $db.t6 TO $definer;
GRANT SELECT ON $db.src6 TO $definer;
CREATE ROW POLICY p_t6 ON $db.t6 USING ow = 'BOB' TO $definer;
CREATE MATERIALIZED VIEW $db.mv6 TO $db.t6 DEFINER = $definer SQL SECURITY DEFINER AS SELECT id, owner FROM $db.src6;
GRANT SELECT ON $db.mv6 TO $invoker;
EOF
as_invoker "SELECT id FROM $db.mv6 ORDER BY id"

echo '-- a policy on an ALIAS column that reads a virtual column'
${CLICKHOUSE_CLIENT} <<EOF
CREATE TABLE $db.t7 (id UInt64, owner String, tv String ALIAS concat(_table, ':', owner)) ENGINE = MergeTree ORDER BY id;
INSERT INTO $db.t7 VALUES (1, 'alice'), (2, 'bob'), (3, 'carol');
GRANT SELECT ON $db.t7 TO $definer;
CREATE ROW POLICY p_t7 ON $db.t7 USING tv = 't7:bob' TO $definer;
CREATE MATERIALIZED VIEW $db.mv7 TO $db.t7 DEFINER = $definer SQL SECURITY DEFINER AS SELECT id, owner FROM $db.src6;
GRANT SELECT ON $db.mv7 TO $invoker;
EOF
as_definer "SELECT id FROM $db.t7 ORDER BY id"
error_code as_invoker "SELECT id FROM $db.mv7 ORDER BY id"

echo '-- a target that cannot take the policy as a filter of its read'
${CLICKHOUSE_CLIENT} <<EOF
CREATE TABLE $db.t8 (id UInt64, owner String, secret String) ENGINE = Log;
INSERT INTO $db.t8 VALUES $rows;
GRANT SELECT ON $db.t8 TO $definer;
CREATE ROW POLICY p_t8 ON $db.t8 USING owner = 'bob' TO $definer;
CREATE MATERIALIZED VIEW $db.mv8 TO $db.t8 DEFINER = $definer SQL SECURITY DEFINER AS SELECT * FROM $db.src;
GRANT SELECT ON $db.mv8 TO $invoker;
EOF
as_invoker "SELECT id, secret FROM $db.mv8 ORDER BY id"
as_invoker "SELECT count() FROM $db.mv8"

echo '-- a view with an inner table'
${CLICKHOUSE_CLIENT} --query "CREATE MATERIALIZED VIEW $db.mv9 ENGINE = MergeTree ORDER BY id DEFINER = $definer SQL SECURITY DEFINER AS SELECT * FROM $db.src"
inner=$(${CLICKHOUSE_CLIENT} --query "SELECT concat('.inner_id.', toString(uuid)) FROM system.tables WHERE database = currentDatabase() AND name = 'mv9'")
${CLICKHOUSE_CLIENT} --query "INSERT INTO $db.\`$inner\` VALUES $rows"
${CLICKHOUSE_CLIENT} --query "CREATE ROW POLICY p_inner ON $db.\`$inner\` USING owner = 'bob' TO $definer"
${CLICKHOUSE_CLIENT} --query "GRANT SELECT ON $db.mv9 TO $invoker"
as_invoker "SELECT id, secret FROM $db.mv9 ORDER BY id"
as_invoker "SELECT count() FROM $db.mv9 SETTINGS optimize_trivial_count_query = 1"

echo '-- a policy on a virtual column'
${CLICKHOUSE_CLIENT} <<EOF
CREATE TABLE $db.t10 (id UInt64, owner String) ENGINE = MergeTree PARTITION BY id ORDER BY id;
INSERT INTO $db.t10 VALUES (1, 'alice'), (2, 'bob'), (3, 'carol');
GRANT SELECT ON $db.t10 TO $definer;
CREATE ROW POLICY p_t10 ON $db.t10 USING _partition_id = '2' TO $definer;
CREATE MATERIALIZED VIEW $db.mv10 TO $db.t10 DEFINER = $definer SQL SECURITY DEFINER AS SELECT id, owner FROM $db.src6;
GRANT SELECT ON $db.mv10 TO $invoker;
EOF
as_definer "SELECT id FROM $db.t10 ORDER BY id"
error_code as_invoker "SELECT id FROM $db.mv10 ORDER BY id"
udf="f_06186_${db}"
${CLICKHOUSE_CLIENT} --query "CREATE FUNCTION $udf AS (x) -> x = _partition_id"
${CLICKHOUSE_CLIENT} --query "ALTER ROW POLICY p_t10 ON $db.t10 USING $udf('2')"
as_definer "SELECT id FROM $db.t10 ORDER BY id"
error_code as_invoker "SELECT id FROM $db.mv10 ORDER BY id"

${CLICKHOUSE_CLIENT} --query "DROP ROW POLICY p_inner ON $db.\`$inner\`"
${CLICKHOUSE_CLIENT} <<EOF
DROP TABLE $db.mv;
DROP TABLE $db.mv4;
DROP TABLE $db.mv6;
DROP TABLE $db.mv7;
DROP TABLE $db.mv8;
DROP TABLE $db.mv9;
DROP TABLE $db.mv10;
DROP ROW POLICY p_target ON $db.target;
DROP ROW POLICY p_t2 ON $db.t2;
DROP ROW POLICY p_sub ON $db.t4;
DROP ROW POLICY p_t6 ON $db.t6;
DROP ROW POLICY p_t7 ON $db.t7;
DROP ROW POLICY p_t8 ON $db.t8;
DROP ROW POLICY p_t10 ON $db.t10;
DROP USER $definer, $invoker;
EOF
${CLICKHOUSE_CLIENT} --query "DROP FUNCTION $udf"
