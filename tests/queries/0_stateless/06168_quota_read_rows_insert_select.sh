#!/usr/bin/env bash
# Tags: no-replicated-database, no-random-detach
# Tag no-replicated-database: there, CREATE ... AS SELECT and POPULATE run from the DDL queue without the user,
# and a refreshable view without APPEND needs a replicated target.
# Tag no-random-detach: the refreshable view reads `src` in the background, and its refresh fails while a query reattaches `src`.

# The rows that the SELECT of an INSERT reads are charged to the read quota, as for the SELECT alone:
# INSERT ... SELECT, CREATE TABLE ... AS SELECT, POPULATE, INSERT ... RETURNING (also the reads of the RETURNING query itself) and the refresh of a refreshable view.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Quotas and users are server-global entities, so scope the names to this test's database.
U="user_06168_${CLICKHOUSE_DATABASE}"
Q="quota_06168_${CLICKHOUSE_DATABASE}"
db=${CLICKHOUSE_DATABASE}

cleanup()
{
    ${CLICKHOUSE_CLIENT} -q "DROP TABLE IF EXISTS ${db}.rv"
    ${CLICKHOUSE_CLIENT} -q "DROP TABLE IF EXISTS ${db}.rv_dist"
    ${CLICKHOUSE_CLIENT} -q "DROP QUOTA IF EXISTS ${Q}"
    ${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS ${U}"
}
cleanup

${CLICKHOUSE_CLIENT} -n -q "
CREATE TABLE ${db}.src (n UInt64) ENGINE = MergeTree ORDER BY n;
INSERT INTO ${db}.src SELECT number FROM numbers(100);
CREATE TABLE ${db}.dst (n UInt64) ENGINE = MergeTree ORDER BY n;
CREATE USER ${U};
GRANT SELECT, INSERT, CREATE TABLE, CREATE VIEW, DROP TABLE ON ${db}.* TO ${U};
GRANT TABLE ENGINE ON Memory TO ${U};
CREATE QUOTA ${Q} FOR INTERVAL 100 year MAX queries = 1000000 TO ${U};
CREATE MATERIALIZED VIEW ${db}.rv REFRESH EVERY 1 YEAR SETTINGS refresh_retries = 0 ENGINE = Memory EMPTY
    DEFINER = ${U} SQL SECURITY DEFINER AS SELECT countIf(n % 7 = 3) AS s FROM ${db}.src;
CREATE TABLE ${db}.src_dist AS ${db}.src ENGINE = Distributed(test_shard_localhost, ${db}, src);
CREATE TABLE ${db}.dst_dist AS ${db}.dst ENGINE = Distributed(test_shard_localhost, ${db}, dst);
-- Both tables are Distributed over the same cluster: the refresh runs the INSERT on the local shard.
CREATE MATERIALIZED VIEW ${db}.rv_dist REFRESH EVERY 1 YEAR SETTINGS refresh_retries = 0 APPEND TO ${db}.dst_dist EMPTY
    DEFINER = ${U} SQL SECURITY DEFINER AS SELECT n FROM ${db}.src_dist
    SETTINGS parallel_distributed_insert_select = 2, prefer_localhost_replica = 1;
"

# Synchronous inserts, so that the written rows are counted when the query returns.
run_as_user() { ${CLICKHOUSE_CLIENT} --user "${U}" --async_insert 0 --async_insert_select_as_async_insert 0 -q "$1"; }
refresh() { ${CLICKHOUSE_CLIENT} -q "SYSTEM REFRESH VIEW ${db}.${1:-rv}; SYSTEM WAIT VIEW ${db}.${1:-rv}"; }

# Under parallel replicas, each replica that runs a piece of an INSERT ... SELECT charges its own reads to its quota, and the
# initial query charges all reads again. In CI the replicas are this same server, so the reads of those pieces are subtracted.
usage()
{
    ${CLICKHOUSE_CLIENT} -q "SYSTEM FLUSH LOGS query_log"
    ${CLICKHOUSE_CLIENT} -q "
        SELECT ifNull(read_rows, 0) - (
                SELECT sum(read_rows) FROM system.query_log
                WHERE event_date >= yesterday() AND has(databases, currentDatabase()) AND user = '${U}'
                    AND type = 'QueryFinish' AND NOT is_initial_query AND query_kind = 'Insert'),
            ifNull(written_rows, 0)
        FROM system.quotas_usage WHERE quota_name = '${Q}'"
}
read -r prev_read prev_written <<< "$(usage)"

# Prints whether the last query read all 100 rows of `src` exactly once and, if given, wrote the expected number of rows.
report()
{
    read -r read_rows written_rows <<< "$(usage)"
    local line="$1\t$(( read_rows - prev_read >= 100 && read_rows - prev_read < 200 ))"
    [ -n "$2" ] && line="${line}\t$(( written_rows - prev_written == $2 ))"
    echo -e "${line}"
    prev_read=${read_rows}
    prev_written=${written_rows}
}

run_as_user "SELECT countIf(n % 7 = 3) FROM ${db}.src" > /dev/null
report "direct SELECT" ""
run_as_user "INSERT INTO ${db}.dst SELECT n FROM ${db}.src"
report "INSERT SELECT" 100
run_as_user "CREATE TABLE ${db}.ctas ENGINE = Memory AS SELECT n FROM ${db}.src"
report "CREATE TABLE AS SELECT" 100
run_as_user "CREATE MATERIALIZED VIEW ${db}.mv ENGINE = Memory POPULATE AS SELECT n FROM ${db}.src"
report "POPULATE" 100
run_as_user "INSERT INTO ${db}.dst RETURNING (SELECT count() FROM ${db}.dst) SELECT n FROM ${db}.src" > /dev/null
report "RETURNING" 100
run_as_user "INSERT INTO ${db}.dst RETURNING (SELECT countIf(n % 7 = 3) FROM ${db}.src) VALUES (1)" > /dev/null
report "RETURNING reads a table, VALUES" 1
run_as_user "INSERT INTO ${db}.dst RETURNING (SELECT countIf(n % 7 = 3) FROM ${db}.src) SELECT dummy FROM system.one" > /dev/null
report "RETURNING reads a table, exempt SELECT" 1
run_as_user "INSERT INTO ${db}.dst SELECT dummy FROM system.one WHERE dummy IN (SELECT n FROM ${db}.src)"
report "system.one with a subquery" 1
refresh
report "refresh" 1
refresh rv_dist
report "refresh over Distributed" ""

# Not charged: a read of only `system.one` (by the SELECT or by the RETURNING query), and an insert without a SELECT.
not_charged()
{
    run_as_user "$2" > /dev/null
    read -r read_rows written_rows <<< "$(usage)"
    echo -e "$1\t$(( read_rows == prev_read ))\t$(( written_rows - prev_written == 1 ))"
    prev_read=${read_rows}
    prev_written=${written_rows}
}
not_charged "exempt system.one" "INSERT INTO ${db}.dst SELECT dummy FROM system.one"
not_charged "VALUES" "INSERT INTO ${db}.dst VALUES (1)"
not_charged "exempt RETURNING" "INSERT INTO ${db}.dst RETURNING (SELECT dummy FROM system.one) VALUES (1)"

# Charged exactly: the rows an INSERT ... RETURNING inserts, and the rows a client sends to input().
# Prints whether the query read exactly $2 rows and wrote exactly $2 rows; its standard input is the caller's.
charged_exactly()
{
    run_as_user "$3" > /dev/null
    read -r read_rows written_rows <<< "$(usage)"
    echo -e "$1\t$(( read_rows - prev_read == $2 ))\t$(( written_rows - prev_written == $2 ))"
    prev_read=${read_rows}
    prev_written=${written_rows}
}
charged_exactly "VALUES RETURNING" 2 "INSERT INTO ${db}.dst RETURNING (SELECT n FROM ${db}.dst) VALUES (1), (2)"
charged_exactly "input()" 3 "INSERT INTO ${db}.dst SELECT n FROM input('n UInt64') FORMAT TSV" <<< $'1\n2\n3'

echo "-- exhausted quota"
${CLICKHOUSE_CLIENT} -q "DROP QUOTA ${Q}"
${CLICKHOUSE_CLIENT} -q "CREATE QUOTA ${Q} FOR INTERVAL 100 year MAX read_rows = 150 TO ${U}"
run_as_user "SELECT countIf(n % 7 = 3) FROM ${db}.src"
run_as_user "SELECT countIf(n % 7 = 3) FROM ${db}.src" 2>&1 | grep -o -m1 "QUOTA_EXCEEDED"
run_as_user "INSERT INTO ${db}.dst SELECT n FROM ${db}.src" 2>&1 | grep -o -m1 "QUOTA_EXCEEDED"
run_as_user "INSERT INTO ${db}.dst RETURNING (SELECT countIf(n % 7 = 3) FROM ${db}.src) VALUES (1)" 2>&1 | grep -o -m1 "QUOTA_EXCEEDED"
printf '1\n' | run_as_user "INSERT INTO ${db}.dst SELECT n FROM input('n UInt64') FORMAT TSV" 2>&1 | grep -o -m1 "QUOTA_EXCEEDED"
refresh 2>&1 | grep -o -m1 "QUOTA_EXCEEDED"

# Under a quota keyed by normalized_query_hash, the reads of a refresh and of a POPULATE land in the bucket of their own query.
# MAX read_rows = 150 lets each bucket take one 100-row read: the POPULATE is allowed and the second refresh is refused.
echo "-- KEYED BY normalized_query_hash"
${CLICKHOUSE_CLIENT} -q "DROP QUOTA ${Q}"
${CLICKHOUSE_CLIENT} -q "CREATE QUOTA ${Q} KEYED BY normalized_query_hash FOR INTERVAL 100 year MAX read_rows = 150 TO ${U}"
refresh
run_as_user "CREATE MATERIALIZED VIEW ${db}.mv2 ENGINE = Memory POPULATE AS SELECT n FROM ${db}.src" && echo "POPULATE allowed"
# Two buckets hold the reads, keyed by the hashes of the refresh and of the CREATE; hash 0 and the session key hold none.
${CLICKHOUSE_CLIENT} -q "SELECT countIf(quota_key NOT IN ('0', '${U}') AND ifNull(read_rows, 0) >= 100), countIf(quota_key IN ('0', '${U}') AND ifNull(read_rows, 0) > 0) FROM system.quotas_usage WHERE quota_name = '${Q}'"
refresh 2>&1 | grep -o -m1 "QUOTA_EXCEEDED"

cleanup
