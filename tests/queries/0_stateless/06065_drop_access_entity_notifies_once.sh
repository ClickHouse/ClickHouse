#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user_a="u_a_${CLICKHOUSE_DATABASE}"
user_b="u_b_${CLICKHOUSE_DATABASE}"
role="r_${CLICKHOUSE_DATABASE}"

recalcs() { $CLICKHOUSE_CLIENT -q "SELECT sum(value) FROM system.events WHERE event = 'RowPolicyCacheRecalculations'"; }

$CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS $user_a, $user_b; DROP ROLE IF EXISTS $role; CREATE USER $user_a, $user_b; CREATE ROLE $role"
$CLICKHOUSE_CLIENT -q "$(for i in {1..100}; do echo "CREATE ROW POLICY p$i ON ${CLICKHOUSE_DATABASE}.t USING 1 TO $user_a, $user_b, $role;"; done)"

e0=$(recalcs)
$CLICKHOUSE_CLIENT --query_id "drop_user_${CLICKHOUSE_DATABASE}" -q "DROP USER $user_a"
e1=$(recalcs)
$CLICKHOUSE_CLIENT --query_id "drop_role_${CLICKHOUSE_DATABASE}" -q "DROP ROLE $role"
e2=$(recalcs)

# The cascade's updates reach the row-policy cache before each DROP returns (on this thread or another one).
echo "drop user delivered $(( e1 > e0 ))"
echo "drop role delivered $(( e2 > e1 ))"

$CLICKHOUSE_CLIENT -q "SYSTEM FLUSH LOGS query_log"

# One rebuild per DROP (a few more if other tests' access changes are delivered by the same call), not one per policy (100).
$CLICKHOUSE_CLIENT -q "
    SELECT if(query_id LIKE 'drop_user%', 'drop user', 'drop role'), ProfileEvents['RowPolicyCacheRecalculations'] < 50
    FROM system.query_log
    WHERE current_database = currentDatabase() AND type = 'QueryFinish'
        AND query_id IN ('drop_user_${CLICKHOUSE_DATABASE}', 'drop_role_${CLICKHOUSE_DATABASE}')
    ORDER BY event_time_microseconds"

# The dropped user and role are gone from every policy.
$CLICKHOUSE_CLIENT -q "SELECT count(), countIf(apply_to_list = ['$user_b']) FROM system.row_policies WHERE database = currentDatabase()"

$CLICKHOUSE_CLIENT -q "DROP ROW POLICY $(seq -s, -f 'p%g' 1 100) ON ${CLICKHOUSE_DATABASE}.t; DROP USER $user_b"
