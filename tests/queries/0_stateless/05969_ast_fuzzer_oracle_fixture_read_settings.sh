#!/usr/bin/env bash
# Tags: no-fasttest, long, no-replicated-database
# no-fasttest: ast_fuzzer_runs / ast_fuzzer_oracle are EXPERIMENTAL-tier settings and
#              are not allowed when `allow_feature_tier=0` (the Fast test default).
# long: the fixture oracles run on a random 1/40 to 1/50 of the checked queries.
# no-replicated-database: `OracleFixture` refuses to create tables in a Replicated database.
#
# The fixture oracles read their tables back under the settings of the fixture, not of the caller:
# a caller with `apply_deleted_mask = 0` sees the rows a lightweight DELETE removed, and one with
# `apply_patch_parts = 0` does not see a lightweight UPDATE. Neither may make the DELETE or the
# UPDATE probe report a mismatch.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The fixture probes do not depend on the fuzzed query. A seed without a table leaves the other
# oracles nothing to check, so a query costs little more than its probes, when any run.
rounds=$(for _ in $(seq 1 200); do echo "SELECT 1;"; done)

# The number of DELETE mutations the DELETE probe ran in this database.
delete_probes()
{
    $CLICKHOUSE_CLIENT --query "
        SYSTEM FLUSH LOGS query_log;
        SELECT count() FROM system.query_log
        WHERE event_date >= yesterday() AND type = 'QueryFinish' AND is_internal
            AND current_database = currentDatabase() AND startsWith(query, 'DELETE FROM __oracle_fx_del_')"
}

mismatches=0
for _ in $(seq 1 10)
do
    batch_mismatches=$($CLICKHOUSE_CLIENT --ignore-error --query "
        SET send_logs_level = 'none';
        SET apply_deleted_mask = 0, apply_patch_parts = 0;
        SET ast_fuzzer_runs = 1, ast_fuzzer_oracle = 1;
        $rounds
    " 2>&1 >/dev/null | grep -c 'oracle mismatch')
    mismatches=$((mismatches + batch_mismatches))
    [[ $(delete_probes) -gt 0 ]] && break
done

echo "oracle mismatches: $mismatches"
echo "DELETE probe ran: $([[ $(delete_probes) -gt 0 ]] && echo 1 || echo 0)"
$CLICKHOUSE_CLIENT --query "
    SELECT 'fixture tables left', count() FROM system.tables
    WHERE database = currentDatabase() AND name LIKE '\\\\_\\\\_oracle\\\\_fx\\\\_%';
"
