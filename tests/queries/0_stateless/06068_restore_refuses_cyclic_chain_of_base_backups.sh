#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: requires S3

CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

function s3_url() { echo "http://localhost:11111/test/backups/$CLICKHOUSE_DATABASE/cyclic_chain_$1"; }
function s3_location() { echo "S3('$(s3_url "$1")', 'test', 'testtest')"; }
function metadata() { echo "s3('$(s3_url "$1")/.backup', 'test', 'testtest', 'LineAsString')"; }

db=$CLICKHOUSE_DATABASE
$CLICKHOUSE_CLIENT -m -q "
    CREATE TABLE $db.t (x UInt8) ENGINE = MergeTree ORDER BY x;
    INSERT INTO $db.t VALUES (1);
"
$CLICKHOUSE_CLIENT -q "BACKUP TABLE $db.t TO $(s3_location a) FORMAT Null"
$CLICKHOUSE_CLIENT -q "BACKUP TABLE $db.t TO $(s3_location b) SETTINGS base_backup = $(s3_location a) FORMAT Null"

sql_entry="<name>metadata/$db/t[.]sql</name><size>[0-9]+</size><checksum>[0-9a-f]+</checksum>"

echo 'b inherits the definition of the table from a'
$CLICKHOUSE_CLIENT --param_re="${sql_entry}<use_base>true</use_base>" -q "SELECT countIf(match(line, {re:String})) FROM $(metadata b)"

echo 'a chain that does not return to itself is restored'
$CLICKHOUSE_CLIENT -q "RESTORE TABLE $db.t AS $db.t2 FROM $(s3_location b) FORMAT Null"
$CLICKHOUSE_CLIENT -q "SELECT x FROM $db.t2"
$CLICKHOUSE_CLIENT -q "DROP TABLE $db.t2 SYNC"

# Make a an incremental backup over b, which inherits the definition of the table from b too.
uuid_b=$($CLICKHOUSE_CLIENT -q "SELECT extract(line, '<uuid>([^<]+)</uuid>') FROM $(metadata b) WHERE position(line, '<uuid>') > 0")
base_of_a="<base_backup>$(s3_location b)</base_backup><base_backup_uuid>$uuid_b</base_backup_uuid>"
entry_a=$($CLICKHOUSE_CLIENT --param_re="$sql_entry" -q "SELECT extract(line, {re:String}) FROM $(metadata a) WHERE match(line, {re:String})")
content=$($CLICKHOUSE_CLIENT --param_entry="$entry_a" --param_base="$base_of_a" -q "
    SELECT replaceOne(replaceOne(line, {entry:String}, concat({entry:String}, '<use_base>true</use_base>')), '</uuid>', concat('</uuid>', {base:String}))
    FROM $(metadata a) FORMAT LineAsString")
$CLICKHOUSE_CLIENT -q "INSERT INTO FUNCTION $(metadata a) SETTINGS s3_truncate_on_insert = 1 FORMAT LineAsString" <<< "$content"

echo 'a inherits the definition of the table from b'
$CLICKHOUSE_CLIENT --param_re="${sql_entry}<use_base>true</use_base>" --param_base="$base_of_a" -q "
    SELECT countIf(match(line, {re:String})), countIf(position(line, {base:String}) > 0) FROM $(metadata a)"

for on_cluster in '' ' ON CLUSTER test_shard_localhost'; do
    echo "restore$on_cluster"
    $CLICKHOUSE_CLIENT -q "RESTORE TABLE $db.t AS $db.t2$on_cluster FROM $(s3_location b) FORMAT Null" 2>&1 \
        | grep -cE 'chain of base backups returns to.*WRONG_BASE_BACKUP'
    $CLICKHOUSE_CLIENT -q "EXISTS TABLE $db.t2"
done
