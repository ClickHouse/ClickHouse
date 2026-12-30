#!/usr/bin/env bash
# Tags: no-replicated-database, no-ordinary-database, no-fasttest
# Tag no-replicated-database: tables of `Replicated` databases are not reattached.
# Tag no-ordinary-database: transactions are not supported in `Ordinary` databases.
# Tag no-fasttest: transactions need Keeper.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `reattach_tables_before_query_execution_probability` runs `DETACH` and `ATTACH` with full access,
# so it must reattach only the tables that the user could reattach itself: it requires `ALL ON *.*`.
# A `GenerateRandom` table without a seed shows whether it was reattached: it chooses a new seed when it is attached.

user="user_05617_${CLICKHOUSE_DATABASE}"

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE gen (x UInt64) ENGINE = GenerateRandom;
    DROP USER IF EXISTS $user;
    CREATE USER $user IDENTIFIED WITH no_password SETTINGS readonly = 2;
    GRANT SELECT ON ${CLICKHOUSE_DATABASE}.gen TO $user;
"

function sample()
{
    $CLICKHOUSE_CLIENT --user "$user" -q "SELECT x FROM gen LIMIT 1 SETTINGS max_threads = 1"
}

# The check whether the table is in use is a short probe of its locks, which can fail under load
# (e.g. a query of another test reads all tables with `merge`), and then the table is skipped. Retry until it is reattached.
function reattached_with_retries()
{
    local before after
    before=$(sample)
    for _ in {1..100}
    do
        $CLICKHOUSE_CLIENT "$@" -q "SELECT 1 FORMAT Null SETTINGS reattach_tables_before_query_execution_probability = 1"
        after=$(sample)
        [ "$before" != "$after" ] && return 0
    done
    return 1
}

before=$(sample)
$CLICKHOUSE_CLIENT --user "$user" -q "SELECT 1 FORMAT Null SETTINGS reattach_tables_before_query_execution_probability = 1"
after=$(sample)
[ "$before" = "$after" ] && echo "restricted user: not reattached" || echo "restricted user: reattached"

reattached_with_retries && echo "default user: reattached" || echo "default user: not reattached"

# `ATTACH` checks much more than the grants on the table itself (`TABLE ENGINE` on its engine, the grants on the targets
# of a materialized view, ...), so only a user with `ALL ON *.*` gets the tables reattached.
$CLICKHOUSE_CLIENT -q "
    DROP USER $user;
    CREATE USER $user IDENTIFIED WITH no_password;
    GRANT SELECT, DROP TABLE, DROP VIEW, CREATE TABLE, CREATE VIEW ON ${CLICKHOUSE_DATABASE}.* TO $user;
    GRANT TABLE ENGINE ON GenerateRandom TO $user;
"

before=$(sample)
$CLICKHOUSE_CLIENT --user "$user" -q "SELECT 1 FORMAT Null SETTINGS reattach_tables_before_query_execution_probability = 1"
after=$(sample)
[ "$before" = "$after" ] && echo "user with grants on the database: not reattached" || echo "user with grants on the database: reattached"

$CLICKHOUSE_CLIENT -q "GRANT CURRENT GRANTS ON *.* TO $user"

reattached_with_retries --user "$user" && echo "user with ALL: reattached" || echo "user with ALL: not reattached"

# A table defined with a table function is recreated by executing the function on `ATTACH`, which has its own access checks,
# so it is not reattached even for the default user. `generateRandom` without a seed also chooses a new seed when it is attached.
$CLICKHOUSE_CLIENT -q "CREATE TABLE gen_func AS generateRandom('x UInt64')"

function sample_func()
{
    $CLICKHOUSE_CLIENT -q "SELECT x FROM gen_func LIMIT 1 SETTINGS max_threads = 1"
}

before=$(sample_func)
$CLICKHOUSE_CLIENT --user "$user" -q "SELECT 1 FORMAT Null SETTINGS reattach_tables_before_query_execution_probability = 1"
after=$(sample_func)
[ "$before" = "$after" ] && echo "table function, user with ALL: not reattached" || echo "table function, user with ALL: reattached"

before=$(sample_func)
$CLICKHOUSE_CLIENT -q "SELECT 1 FORMAT Null SETTINGS reattach_tables_before_query_execution_probability = 1"
after=$(sample_func)
[ "$before" = "$after" ] && echo "table function, default user: not reattached" || echo "table function, default user: reattached"

$CLICKHOUSE_CLIENT -q "DROP USER $user"

# A transaction keeps the tables it has modified until it is finished, so the queries inside it must not reattach tables,
# otherwise `DETACH ... SYNC` would wait for the end of the transaction forever.
# Parallel replicas do not support transactions.

$CLICKHOUSE_CLIENT -q "CREATE TABLE mt (x UInt64) ENGINE = MergeTree ORDER BY x"

# The implicit transaction below must see the committed row.
$CLICKHOUSE_CLIENT --wait_changes_become_visible_after_commit_mode wait_visible --reattach_tables_before_query_execution_probability 1 --async_insert 0 --enable_parallel_replicas 0 --max_execution_time 60 -q "
    BEGIN TRANSACTION;
    INSERT INTO mt VALUES (1);
    COMMIT;
    BEGIN TRANSACTION;
    INSERT INTO mt VALUES (2);
    ROLLBACK;
    SELECT 'transactions', groupArray(x) FROM mt;
"

# Only check that the queries finish: the visibility of the data inserted in an implicit transaction depends on the table engine
# (e.g. it differs for `SharedMergeTree`).
$CLICKHOUSE_CLIENT --reattach_tables_before_query_execution_probability 1 --async_insert 0 --enable_parallel_replicas 0 --implicit_transaction 1 --max_execution_time 60 -q "
    INSERT INTO mt VALUES (3);
    SELECT 'implicit transaction', count() > 0 FROM mt;
"
