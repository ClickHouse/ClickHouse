#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree, no-random-detach
# no-shared-merge-tree: the test reads the MUTATE_PART entry of the replication queue.
# Tag no-random-detach: the fail reason of a mutation of a `MergeTree` table is kept in memory and is lost when the table is reattached

# The exception message of a failed mutation can quote the table's values, so `latest_fail_reason` of system.mutations
# and `last_exception` of system.replication_queue need SELECT on the table, and are hidden under a row policy.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

u_show="u_show_${CLICKHOUSE_DATABASE}"
u_col="u_col_${CLICKHOUSE_DATABASE}"
u_pol="u_pol_${CLICKHOUSE_DATABASE}"
u_true="u_true_${CLICKHOUSE_DATABASE}"
u_sel="u_sel_${CLICKHOUSE_DATABASE}"
u_unm="u_unm_${CLICKHOUSE_DATABASE}"
users=("$u_show" "$u_col" "$u_pol" "$u_true" "$u_sel" "$u_unm")

cleanup()
{
    $CLICKHOUSE_CLIENT --kill_throw_if_noop 0 -q "KILL MUTATION WHERE database = '${CLICKHOUSE_DATABASE}' SYNC" > /dev/null
    for table in t t_r; do
        $CLICKHOUSE_CLIENT -q "DROP ROW POLICY IF EXISTS p_pol ON ${CLICKHOUSE_DATABASE}.${table}"
        $CLICKHOUSE_CLIENT -q "DROP ROW POLICY IF EXISTS p_true ON ${CLICKHOUSE_DATABASE}.${table}"
        $CLICKHOUSE_CLIENT -q "DROP ROW POLICY IF EXISTS p_rest ON ${CLICKHOUSE_DATABASE}.${table}"
    done
    for user in "${users[@]}"; do
        $CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS ${user}"
    done
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS t SYNC"
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS t_r SYNC"
}

trap cleanup EXIT

cleanup

$CLICKHOUSE_CLIENT -m -q "
    CREATE TABLE t (id UInt64, n UInt64, secret String) ENGINE = MergeTree ORDER BY id;
    CREATE TABLE t_r (id UInt64, n UInt64, secret String) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_r', '1') ORDER BY id;
    INSERT INTO t VALUES (1, 0, 'CONFIDENTIAL-3');
    INSERT INTO t_r VALUES (1, 0, 'CONFIDENTIAL-3');
    ALTER TABLE t UPDATE n = toUInt64(secret) WHERE 1 SETTINGS mutations_sync = 0, alter_update_mode = 'heavy';
    ALTER TABLE t_r UPDATE n = toUInt64(secret) WHERE 1 SETTINGS mutations_sync = 0, alter_update_mode = 'heavy';
"

for user in "${users[@]}"; do
    $CLICKHOUSE_CLIENT -m -q "
        CREATE USER ${user} IDENTIFIED WITH no_password;
        GRANT SELECT ON system.mutations TO ${user};
        GRANT SELECT ON system.replication_queue TO ${user};
    "
done

for table in t t_r; do
    $CLICKHOUSE_CLIENT -m -q "
        GRANT SHOW TABLES ON ${CLICKHOUSE_DATABASE}.${table} TO ${u_show};
        GRANT SELECT(id, n) ON ${CLICKHOUSE_DATABASE}.${table} TO ${u_col};
        GRANT SELECT ON ${CLICKHOUSE_DATABASE}.${table} TO ${u_pol}, ${u_true}, ${u_sel};
        GRANT SELECT ON ${CLICKHOUSE_DATABASE}.${table} TO ${u_unm};
        CREATE ROW POLICY p_pol ON ${CLICKHOUSE_DATABASE}.${table} USING id != 1 TO ${u_pol};
        CREATE ROW POLICY p_true ON ${CLICKHOUSE_DATABASE}.${table} USING 1 TO ${u_true};
        CREATE ROW POLICY p_rest ON ${CLICKHOUSE_DATABASE}.${table} USING 1 TO ALL EXCEPT ${u_pol}, ${u_true}, ${u_unm};
    "
done

# Wait until both mutations have failed, and the queue entry of the replicated one too.
for _ in {1..600}; do
    failed=$($CLICKHOUSE_CLIENT -q "
        SELECT (SELECT countIf(latest_fail_reason != '') FROM system.mutations WHERE database = '${CLICKHOUSE_DATABASE}')
            + (SELECT countIf(last_exception != '') FROM system.replication_queue WHERE database = '${CLICKHOUSE_DATABASE}' AND type = 'MUTATE_PART')")
    [ "$failed" = 3 ] && break
    sleep 0.2
done
[ "$failed" = 3 ] || echo "The mutations have not failed: ${failed}"

# The values are never printed, only whether the message is shown and whether it quotes the value.
probe()
{
    local label=$1
    shift
    $CLICKHOUSE_CLIENT "$@" -q "
        SELECT '${label}', table, latest_fail_reason != '', position(latest_fail_reason, 'CONFIDENTIAL') > 0, latest_fail_error_code_name
        FROM system.mutations
        WHERE database = '${CLICKHOUSE_DATABASE}'
        ORDER BY table"
    $CLICKHOUSE_CLIENT "$@" -q "
        SELECT '${label}', table, countIf(last_exception != ''), countIf(position(last_exception, 'CONFIDENTIAL') > 0)
        FROM system.replication_queue
        WHERE database = '${CLICKHOUSE_DATABASE}'
        GROUP BY table"
    # `KILL MUTATION ... TEST` selects from system.mutations with the user's rights, so it cannot test the message either.
    $CLICKHOUSE_CLIENT "$@" -q "
        KILL MUTATION WHERE database = '${CLICKHOUSE_DATABASE}' AND latest_fail_reason LIKE '%CONFIDENTIAL%' TEST" | wc -l
}

probe 'admin'
probe 'SHOW TABLES' --user "${u_show}"
probe 'SELECT(id, n)' --user "${u_col}"
probe 'row policy' --user "${u_pol}"
probe 'always true row policy' --user "${u_true}"
probe 'SELECT' --user "${u_sel}"

# A user none of the table's row policies is for: when `throw_on_unmatched_row_policies` refuses their reads of
# the table, the message is empty; otherwise they read every row and see it. The status rows stay either way.
for table in t t_r; do
    out=$($CLICKHOUSE_CLIENT --user "${u_unm}" -q "SELECT count() FROM ${CLICKHOUSE_DATABASE}.${table}" 2>&1)
    [[ "$out" == *ACCESS_DENIED* ]] && refused=1 || refused=0
    $CLICKHOUSE_CLIENT --user "${u_unm}" --param_refused="${refused}" -q "
        SELECT 'unmatched', table, latest_fail_error_code_name, (latest_fail_reason = '') = {refused:UInt8}
        FROM system.mutations
        WHERE database = '${CLICKHOUSE_DATABASE}' AND table = '${table}'"
    if [ "${table}" = t_r ]; then
        $CLICKHOUSE_CLIENT --user "${u_unm}" --param_refused="${refused}" -q "
            SELECT 'unmatched', table, countIf(type = 'MUTATE_PART'), (countIf(last_exception != '') = 0) = {refused:UInt8}
            FROM system.replication_queue
            WHERE database = '${CLICKHOUSE_DATABASE}' AND table = '${table}'
            GROUP BY table"
    fi
done
