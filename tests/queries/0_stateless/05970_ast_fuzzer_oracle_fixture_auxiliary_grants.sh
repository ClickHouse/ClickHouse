#!/usr/bin/env bash
# Tags: no-fasttest, long, no-replicated-database
# no-fasttest: ast_fuzzer_runs / ast_fuzzer_oracle are EXPERIMENTAL-tier settings and
#              are not allowed when `allow_feature_tier=0` (the Fast test default).
# long: the fixture oracles run on a random 1/40 to 1/50 of the checked queries.
# no-replicated-database: `OracleFixture` refuses to create tables in a Replicated database.
#
# A fixture creates an auxiliary object (a row policy, a dictionary, a materialized view) only if the
# caller may also drop it: a caller that may create these objects but not drop them must not be left
# with one after a probe.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="user_05970_${CLICKHOUSE_DATABASE}"
$CLICKHOUSE_CLIENT --query "
    DROP USER IF EXISTS $user;
    CREATE USER $user IDENTIFIED WITH no_password;
    GRANT SELECT, INSERT, ALTER, CREATE TABLE, DROP TABLE ON ${CLICKHOUSE_DATABASE}.* TO $user;
    GRANT CREATE ROW POLICY, CREATE DICTIONARY, CREATE VIEW ON ${CLICKHOUSE_DATABASE}.* TO $user;
    GRANT TABLE ENGINE ON MergeTree, TABLE ENGINE ON SummingMergeTree TO $user;
    GRANT SELECT ON system.* TO $user;
"

# The fixture probes do not depend on the fuzzed query. A seed without a table leaves the other
# oracles nothing to check, so a query costs little more than its probes, when any run.
rounds=$(for _ in $(seq 1 200); do echo "SELECT 1;"; done)

# The number of times the row-policy probe created its table in this database, before it would create
# its policy.
row_policy_probes()
{
    $CLICKHOUSE_CLIENT --query "
        SYSTEM FLUSH LOGS query_log;
        SELECT count() FROM system.query_log
        WHERE event_date >= yesterday() AND type = 'QueryFinish' AND is_internal
            AND current_database = currentDatabase() AND startsWith(query, 'CREATE TABLE __oracle_fx_rowpol_')"
}

for _ in $(seq 1 10)
do
    $CLICKHOUSE_CLIENT --user "$user" --ignore-error --query "
        SET send_logs_level = 'none';
        SET ast_fuzzer_runs = 1, ast_fuzzer_oracle = 1;
        $rounds
    " >/dev/null 2>&1
    [[ $(row_policy_probes) -gt 0 ]] && break
done

echo "row-policy probe ran: $([[ $(row_policy_probes) -gt 0 ]] && echo 1 || echo 0)"
$CLICKHOUSE_CLIENT --query "
    SELECT 'row policies left', count() FROM system.row_policies WHERE database = currentDatabase();
    SELECT 'dictionaries left', count() FROM system.dictionaries WHERE database = currentDatabase();
    SELECT 'fixture objects left', count() FROM system.tables
    WHERE database = currentDatabase() AND name LIKE '\\\\_\\\\_oracle\\\\_%';
    DROP USER $user;
"
