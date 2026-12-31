#!/usr/bin/env bash
# Tags: no-fasttest, long, no-replicated-database
# no-fasttest: ast_fuzzer_runs / ast_fuzzer_oracle are EXPERIMENTAL-tier settings and
#              are not allowed when `allow_feature_tier=0` (the Fast test default).
# long: the fixture oracles run on a random 1/40 to 1/50 of the checked queries.
# no-replicated-database: `OracleFixture` refuses to create tables in a Replicated database.
#
# A fixture creates an auxiliary object (a row policy, a dictionary, a materialized view) only if the
# caller may also drop it: a caller that may create these objects but not drop them must not be left
# with one after a probe. Nor may a temporary table of the session with the name of an auxiliary
# object make the teardown drop that temporary table and leave the object behind.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `ast_fuzzer_oracles` runs only the oracles this test checks: every self-seeded oracle runs on a random
# 1/40 to 1/50 of the queries whatever they are, and creates and drops tables of its own.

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
        SET ast_fuzzer_runs = 1, ast_fuzzer_oracle = 1, ast_fuzzer_oracles = 'RowPolicy,DictGet,ViewTtl';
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

# A session whose temporary tables have the names of the materialized view of the view probe and of the
# dictionary of the dictGet probe. The names of the fixture objects are derived from the id of the query
# (see `OracleFixture::allocName`), and the client gives each query of a session the same id.
query_id="${CLICKHOUSE_DATABASE}_05970"
tag=$($CLICKHOUSE_CLIENT --query "SELECT leftPad(lower(hex(sipHash64('$query_id'))), 16, '0')")
mv="__oracle_mv_viewttl_${tag}_0_base"
dict="__oracle_dict_dict_${tag}_0_src"

# The number of times the view probe and the dictGet probe created their first table, right before the
# view or the dictionary.
shadowed_probes()
{
    $CLICKHOUSE_CLIENT --query "
        SYSTEM FLUSH LOGS query_log;
        SELECT countIf(startsWith(query, 'CREATE TABLE __oracle_fx_viewttl_${tag}_0_base ')) > 0
            AND countIf(startsWith(query, 'CREATE TABLE __oracle_fx_dict_${tag}_0_src ')) > 0
        FROM system.query_log
        WHERE event_date >= yesterday() AND type = 'QueryFinish' AND is_internal AND current_database = currentDatabase()"
}

temporary_changed=0
for _ in $(seq 1 10)
do
    output=$($CLICKHOUSE_CLIENT --query_id "$query_id" --ignore-error --query "
        CREATE TEMPORARY TABLE $mv (saved UInt8) ENGINE = Memory;
        CREATE TEMPORARY TABLE $dict (saved UInt8) ENGINE = Memory;
        INSERT INTO $mv VALUES (1);
        INSERT INTO $dict VALUES (1);
        SET send_logs_level = 'none';
        SET ast_fuzzer_runs = 1, ast_fuzzer_oracle = 1, ast_fuzzer_oracles = 'RowPolicy,DictGet,ViewTtl';
        $rounds
        SET ast_fuzzer_runs = 0, ast_fuzzer_oracle = 0;
        SELECT 'temporary tables changed', (SELECT count() FROM $mv) != 1 OR (SELECT count() FROM $dict) != 1;
    " 2>/dev/null)
    grep -q $'temporary tables changed\t0' <<< "$output" || temporary_changed=1
    [[ $(shadowed_probes) -eq 1 ]] && break
done

echo "view and dictGet probes ran: $(shadowed_probes)"
echo "temporary tables changed: $temporary_changed"
$CLICKHOUSE_CLIENT --query "
    SELECT 'views and dictionaries left', count() FROM system.tables
    WHERE database = currentDatabase() AND engine IN ('MaterializedView', 'View', 'Dictionary');
    SELECT 'dictionaries left', count() FROM system.dictionaries WHERE database = currentDatabase();
"
