#!/usr/bin/env bash
# Tags: no-fasttest, no-encrypted-storage
# Tag no-fasttest: requires S3
# Tag no-encrypted-storage: a Backup database cannot read the parts of a table on an encrypted disk

CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

function s3_url() { echo "http://localhost:11111/test/backups/$CLICKHOUSE_DATABASE/wrong_base_uuid_$1"; }
function s3_location() { echo "S3('$(s3_url "$1")', 'test', 'testtest')"; }
function metadata() { echo "s3('$(s3_url "$1")/.backup', 'test', 'testtest', 'LineAsString')"; }

db=$CLICKHOUSE_DATABASE
$CLICKHOUSE_CLIENT -m -q "
    CREATE TABLE $db.t (x UInt8) ENGINE = MergeTree ORDER BY x;
    SYSTEM STOP MERGES $db.t;
    INSERT INTO $db.t VALUES (1);
    INSERT INTO $db.t VALUES (2);
    INSERT INTO $db.t VALUES (3);
"
$CLICKHOUSE_CLIENT -q "BACKUP TABLE $db.t TO $(s3_location base) FORMAT Null"

# A change in the middle of the definition stores the whole definition in the incremental backups,
# so only the parts are read from the base.
$CLICKHOUSE_CLIENT -q "ALTER TABLE $db.t ADD COLUMN y UInt8 DEFAULT 0"
for name in inc_ok inc_bad; do
    $CLICKHOUSE_CLIENT -q "BACKUP TABLE $db.t TO $(s3_location $name) SETTINGS base_backup = $(s3_location base) FORMAT Null"
done

entry='<size>[0-9]+</size><checksum>[0-9a-f]+</checksum><use_base>true</use_base>'
echo 'the definition is not read from the base'
$CLICKHOUSE_CLIENT --param_re="<name>metadata/$db/t[.]sql</name>$entry" -q "SELECT countIf(match(line, {re:String})) FROM $(metadata inc_bad)"
echo 'the parts are read from the base'
$CLICKHOUSE_CLIENT --param_re="<name>data/$db/t/[^<]+</name>$entry" -q "SELECT countIf(match(line, {re:String})) > 0 FROM $(metadata inc_bad)"

echo 'base with the recorded UUID'
$CLICKHOUSE_CLIENT -q "CREATE DATABASE ${db}_ok ENGINE = Backup('$db', $(s3_location inc_ok))"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM ${db}_ok.t"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.parts WHERE database = '${db}_ok' AND table = 't' AND active"

content=$($CLICKHOUSE_CLIENT -q "
    SELECT replaceRegexpOne(line, '<base_backup_uuid>[^<]+</base_backup_uuid>', '<base_backup_uuid>00000000-0000-0000-0000-000000000001</base_backup_uuid>')
    FROM $(metadata inc_bad) FORMAT LineAsString")
$CLICKHOUSE_CLIENT -q "INSERT INTO FUNCTION $(metadata inc_bad) SETTINGS s3_truncate_on_insert = 1 FORMAT LineAsString" <<< "$content"

echo 'base with a different UUID: restore'
$CLICKHOUSE_CLIENT -q "RESTORE TABLE $db.t AS $db.t_restored FROM $(s3_location inc_bad) FORMAT Null" 2>&1 | grep -c 'has different UUID'

echo 'base with a different UUID: Backup database'
$CLICKHOUSE_CLIENT -q "CREATE DATABASE ${db}_bad ENGINE = Backup('$db', $(s3_location inc_bad))"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM ${db}_bad.t"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.parts WHERE database = '${db}_bad' AND table = 't' AND active"

$CLICKHOUSE_CLIENT -q "DROP DATABASE ${db}_ok"
$CLICKHOUSE_CLIENT -q "DROP DATABASE ${db}_bad"
