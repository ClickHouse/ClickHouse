#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `EXPLAIN cascades_choices = 3` exports the planning statistics of a query as a bundle, one JSON object per line. The
# bundle names each memo group by an identity that does not depend on the data, so after the data changes, the bundle
# as exported, passed in `_internal_cascades_statistics`, gives the plan of the old data again.

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE bundle_fact (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k SETTINGS auto_statistics_types = '';
    CREATE TABLE bundle_dim (k UInt64, name String) ENGINE = MergeTree ORDER BY k SETTINGS auto_statistics_types = '';
    INSERT INTO bundle_fact SELECT number % 1000, number FROM numbers(200000);
    INSERT INTO bundle_dim SELECT number, toString(number) FROM numbers(100);
"

# The settings keep the plan distributed and its shape stable; with the join order search the bundle has relation estimates.
SETTINGS="
    SET enable_cascades_optimizer = 1, make_distributed_plan = 1, distributed_plan_execute_locally = 1;
    SET distributed_plan_fallback_to_local_execution = 0, enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0;
    SET max_rows_to_group_by = 0, use_query_cache = 0, enable_join_runtime_filters = 0, query_plan_optimize_join_order_randomize = 0;
    SET query_plan_optimize_join_order_limit = 10, query_plan_join_swap_table = 'auto';
    SET param__internal_cascades_cluster_node_count = 3;
"
QUERY="SELECT d.name, sum(f.v) FROM bundle_fact f JOIN bundle_dim d ON f.k = d.k GROUP BY d.name ORDER BY d.name LIMIT 5"

function run()
{
    $CLICKHOUSE_CLIENT "$@" -q "$SETTINGS $QUERY_PREFIX $QUERY"
}

# The JSON lines of the bundle in the output of `EXPLAIN cascades_choices = 3`, without the escaping of `TSV`.
function export_bundle()
{
    QUERY_PREFIX="EXPLAIN cascades_choices = 3" run --format TSVRaw "$@" | grep '^{'
}

# The plan without the `Parts` lines, which show the data.
function plan()
{
    QUERY_PREFIX="EXPLAIN" run "$@" | grep -v "Parts:"
}

# Whether some groups of the bundle in `$1` took their statistics from an imported bundle, and whether all did.
function count_imported()
{
    $CLICKHOUSE_LOCAL --input-format LineAsString --structure 'line String' -q "
        SELECT sum(arrayCount(g -> JSONExtractBool(g, 'imported'), groups)) > 0, sum(arrayCount(g -> NOT JSONExtractBool(g, 'imported'), groups)) = 0
        FROM (SELECT JSONExtractArrayRaw(line, 'groups') AS groups FROM table)" <<< "$1"
}

PLAN=$(plan)
BUNDLE=$(export_bundle)
echo "lines of the bundle: $(wc -l <<< "$BUNDLE")"

# The fact table becomes small and the dimension table large, so the search makes another plan.
$CLICKHOUSE_CLIENT -q "
    TRUNCATE TABLE bundle_fact;
    TRUNCATE TABLE bundle_dim;
    INSERT INTO bundle_fact SELECT number % 1000, number FROM numbers(100);
    INSERT INTO bundle_dim SELECT number, toString(number) FROM numbers(200000);
"

[ "$(plan)" != "$PLAN" ] && echo "without the bundle: another plan" || echo "without the bundle: the same plan"
for scope in all leaves; do
    [ "$(plan --param__internal_cascades_statistics="$BUNDLE" --param__internal_cascades_statistics_scope="$scope")" == "$PLAN" ] \
        && echo "with the bundle, scope $scope: the plan of the old data" || echo "with the bundle, scope $scope: another plan"
done

echo "groups of a new export: some imported, all imported:"
count_imported "$(export_bundle --param__internal_cascades_statistics="$BUNDLE")"

echo "counters of a query with the bundle:"
QUERY_PREFIX="" run --param__internal_cascades_statistics="$BUNDLE" --log_comment="06320_import_$CLICKHOUSE_DATABASE" --format Null
$CLICKHOUSE_CLIENT -q "
    SYSTEM FLUSH LOGS query_log;
    SELECT max(ProfileEvents['CascadesImportedStatisticsApplied']) > 0, max(ProfileEvents['JoinOrderImportedRelationsApplied']) > 0
    FROM system.query_log
    WHERE current_database = currentDatabase() AND log_comment = '06320_import_$CLICKHOUSE_DATABASE' AND type = 'QueryFinish'"

echo "errors:"
run --param__internal_cascades_statistics="$BUNDLE" --param__internal_cascades_statistics_scope="some" 2>&1 | grep -o -m1 "Code: 36"
run --param__internal_cascades_statistics='{"version": 2}' 2>&1 | grep -o -m1 "Code: 36"
run --param__internal_cascades_statistics='not json' 2>&1 | grep -o -m1 "Code: 36"

$CLICKHOUSE_CLIENT -q "DROP TABLE bundle_fact; DROP TABLE bundle_dim;"
