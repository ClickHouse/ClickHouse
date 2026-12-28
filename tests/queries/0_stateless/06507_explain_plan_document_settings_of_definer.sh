#!/usr/bin/env bash
# A view with `SQL SECURITY DEFINER` runs with the settings of its definer. A plan document runs with the settings of the
# query, so the export refuses the view when its definer gives another value to a setting.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

definer="definer_${CLICKHOUSE_DATABASE}"
other_definer="other_definer_${CLICKHOUSE_DATABASE}"
options=(--allow_experimental_query_plan_document 1 --enable_parallel_replicas 0 --automatic_parallel_replicas_mode 0
    --make_distributed_plan 0 --query_plan_remove_unused_columns 1 --least_greatest_legacy_null_behavior 0)

$CLICKHOUSE_CLIENT -m -q "
    CREATE TABLE definer_values (x UInt64, n Nullable(UInt64)) ENGINE = MergeTree ORDER BY x;
    INSERT INTO definer_values VALUES (1, NULL), (2, 2);
    CREATE USER $definer SETTINGS least_greatest_legacy_null_behavior = 1 CONST, sql_security_view_isolation = 'transparent';
    GRANT SELECT ON ${CLICKHOUSE_DATABASE}.definer_values TO $definer;
    CREATE VIEW view_of_definer DEFINER = $definer SQL SECURITY DEFINER AS SELECT x, greatest(n, x) AS g FROM definer_values;
    CREATE VIEW view_of_invoker SQL SECURITY INVOKER AS SELECT x, greatest(n, x) AS g FROM definer_values;
    CREATE USER $other_definer;
    GRANT SELECT ON ${CLICKHOUSE_DATABASE}.definer_values TO $other_definer;
    CREATE VIEW view_of_other_definer DEFINER = $other_definer SQL SECURITY DEFINER AS SELECT x, n FROM definer_values;
"

for view in view_of_definer view_of_invoker; do
    echo "$view"
    $CLICKHOUSE_CLIENT "${options[@]}" -q "SELECT g FROM $view ORDER BY x"
    $CLICKHOUSE_CLIENT "${options[@]}" -q "EXPLAIN plan_document = 1 SELECT g FROM $view FORMAT TSVRaw" 2>&1 \
        | grep -oE 'another value to the setting .* than this query|"greatest[^"]*"' | sort -u
done

echo "the definer has no settings"
$CLICKHOUSE_CLIENT "${options[@]}" -q "EXPLAIN plan_document = 1 SELECT greatest(n, x) AS g FROM view_of_other_definer FORMAT TSVRaw" \
    | grep -oE '"greatest[^"]*"'

$CLICKHOUSE_CLIENT -m -q "
    DROP VIEW view_of_other_definer;
    DROP VIEW view_of_definer;
    DROP VIEW view_of_invoker;
    DROP USER $definer, $other_definer;
    DROP TABLE definer_values;
"
