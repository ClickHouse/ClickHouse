#!/usr/bin/env bash
# Tags: no-parallel, no-fasttest
# no-parallel, no-fasttest: the failpoint pauses every read from a `Merge` table on the server.

# A `Merge` table applies the row policies of its children by the names it found them by. `EXCHANGE TABLES` renames a
# child that a running query holds, and the query must still apply the row policies of that name. This also holds
# when a child is read through a query of its own, which is the case when another child is `Distributed`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

READER="reader_${CLICKHOUSE_DATABASE}"
FAILPOINT="storage_merge_create_children_plans_pause"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT ${FAILPOINT}"
    wait
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS m, m_with_distributed, d, remote_data, t, t_copy"
    $CLICKHOUSE_CLIENT -q "DROP ROW POLICY IF EXISTS p_table ON ${CLICKHOUSE_DATABASE}.t"
    $CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS ${READER}"
}
trap cleanup EXIT
cleanup

$CLICKHOUSE_CLIENT -n -q "
CREATE TABLE t (tenant_id String, v UInt64) ENGINE = MergeTree ORDER BY v;
INSERT INTO t SELECT if(number % 2, 'A', 'B'), number FROM numbers(1000);
CREATE TABLE t_copy AS t;
INSERT INTO t_copy SELECT * FROM t;

CREATE TABLE m ENGINE = Merge(currentDatabase(), '^t\$');

CREATE TABLE remote_data (tenant_id String, v UInt64) ENGINE = MergeTree ORDER BY v;
CREATE TABLE d AS remote_data ENGINE = Distributed(test_shard_localhost, currentDatabase(), remote_data);
CREATE TABLE m_with_distributed ENGINE = Merge(currentDatabase(), '^(t|d)\$');

CREATE USER ${READER};
GRANT SELECT ON ${CLICKHOUSE_DATABASE}.* TO ${READER};
CREATE ROW POLICY p_table ON ${CLICKHOUSE_DATABASE}.t FOR SELECT USING tenant_id = 'B' TO ${READER};
"

# Reads `table` as the reader, and exchanges `t` with `t_copy` when `Merge` has selected its children.
function read_during_exchange()
{
    local table="$1"
    local output="${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_${table}.out"

    $CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT ${FAILPOINT}"
    $CLICKHOUSE_CLIENT --user "${READER}" -q "SELECT countIf(tenant_id = 'A'), count() FROM ${table}" > "${output}" 2>&1 &
    if ! timeout 60 $CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT ${FAILPOINT} PAUSE"
    then
        echo "The reader did not reach the pause"
    fi
    $CLICKHOUSE_CLIENT -q "EXCHANGE TABLES t AND t_copy"
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT ${FAILPOINT}"
    wait
    cat "${output}"
}

echo "Merge over a MergeTree table, EXCHANGE TABLES of the child during the query"
read_during_exchange m

echo "Merge over a MergeTree and a Distributed table, EXCHANGE TABLES of the child during the query"
read_during_exchange m_with_distributed

echo "Read after the exchanges"
$CLICKHOUSE_CLIENT --user "${READER}" -q "SELECT countIf(tenant_id = 'A'), count() FROM m"
