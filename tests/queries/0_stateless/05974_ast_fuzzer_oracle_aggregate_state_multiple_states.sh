#!/usr/bin/env bash
# Tags: no-fasttest, long, no-replicated-database
# no-fasttest: ast_fuzzer_runs / ast_fuzzer_oracle are EXPERIMENTAL-tier settings and
#              are not allowed when `allow_feature_tier=0` (the Fast test default).
# long: every fuzzed query is checked by the oracles.
# no-replicated-database: the fixture oracles do not create scratch tables in a Replicated database, so this
#                         oracle never runs there.
#
# The aggregate-state-column oracle writes -State rows into an AggregatingMergeTree and compares the -Merge read
# with the plain aggregate. Its inserts must overlap on keys, so that the read combines several independent states
# of a key: the oracle checks that some key has at least two state rows before and after the read and skips
# otherwise. Only then does it run OPTIMIZE FINAL and compare again, so an OPTIMIZE in the query log shows the
# probe ran with several states per key.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_CLIENT --query "
    CREATE TABLE t_aggregate_state_seed (x UInt64) ENGINE = MergeTree ORDER BY x;
    INSERT INTO t_aggregate_state_seed SELECT number FROM numbers(10);
"

# The oracle runs on one query in 40.
rounds=$(for _ in $(seq 1 600); do echo "SELECT count() FROM t_aggregate_state_seed WHERE x > 3;"; done)
mismatches=$($CLICKHOUSE_CLIENT --ignore-error --query "
    SET send_logs_level = 'none';
    SET ast_fuzzer_runs = 1, ast_fuzzer_oracle = 1, ast_fuzzer_oracles = 'AggregateStateColumn';
    $rounds
" 2>&1 >/dev/null | grep -c 'oracle mismatch')
echo "oracle mismatches: $mismatches"

$CLICKHOUSE_CLIENT --query "
    SYSTEM FLUSH LOGS query_log;
    SELECT 'probe ran with several states per key', count() > 0 FROM system.query_log
    WHERE event_date >= yesterday() AND is_internal AND current_database = currentDatabase()
        AND type = 'QueryFinish' AND query ILIKE 'OPTIMIZE TABLE %amt% FINAL';
    DROP TABLE t_aggregate_state_seed;
"
