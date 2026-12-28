#!/usr/bin/env bash
# Tags: no-parallel, no-fasttest
# no-parallel, no-fasttest: the failpoint pauses the first read through any `Alias` on the server.

# The row policies of an `Alias` include those of the tables it reads through, found by the name of its target.
# If `EXCHANGE TABLES` changes what the target name refers to while a query reads the `Alias`, the query must still
# read the tables whose row policies it applied.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

READER="reader_${CLICKHOUSE_DATABASE}"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT alias_read_pause_before_target_lookup"
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS reader_alias, target, replacement, protected"
    $CLICKHOUSE_CLIENT -q "DROP ROW POLICY IF EXISTS p_protected ON ${CLICKHOUSE_DATABASE}.protected"
    $CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS ${READER}"
}
trap cleanup EXIT
cleanup

$CLICKHOUSE_CLIENT -n -q "
CREATE TABLE target (tenant_id String, v UInt64) ENGINE = MergeTree ORDER BY tenant_id;
INSERT INTO target SELECT 'B', number FROM numbers(300);

CREATE TABLE protected (tenant_id String, v UInt64) ENGINE = MergeTree ORDER BY tenant_id;
INSERT INTO protected SELECT if(number % 2, 'A', 'B'), number FROM numbers(1000);

CREATE TABLE reader_alias ENGINE = Alias('target');
CREATE TABLE replacement ENGINE = Alias('protected');

CREATE USER ${READER};
GRANT SELECT ON ${CLICKHOUSE_DATABASE}.reader_alias TO ${READER};
GRANT SELECT ON ${CLICKHOUSE_DATABASE}.target TO ${READER};
GRANT SELECT ON ${CLICKHOUSE_DATABASE}.protected TO ${READER};
CREATE ROW POLICY p_protected ON ${CLICKHOUSE_DATABASE}.protected FOR SELECT USING tenant_id = 'B' TO ${READER};
"

# The query collects the row policies of `reader_alias` and `target` (there are none), then pauses before the read
# looks up `target` again. The exchange turns `target` into an `Alias` of `protected` in between.
$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT alias_read_pause_before_target_lookup"
$CLICKHOUSE_CLIENT --user "${READER}" -q "SELECT countIf(tenant_id = 'A'), count() FROM reader_alias" > "${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_reader.out" 2>&1 &
$CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT alias_read_pause_before_target_lookup PAUSE"
$CLICKHOUSE_CLIENT -q "EXCHANGE TABLES target AND replacement"
$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT alias_read_pause_before_target_lookup"
wait

echo "Read during the exchange"
cat "${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_reader.out"

echo "Read after the exchange"
$CLICKHOUSE_CLIENT --user "${READER}" -q "SELECT countIf(tenant_id = 'A'), count() FROM reader_alias"
