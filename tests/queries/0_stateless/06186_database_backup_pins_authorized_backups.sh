#!/usr/bin/env bash
# Tags: no-fasttest, zookeeper, no-encrypted-storage
# Tag no-fasttest: requires S3.
# Tag zookeeper: the `ON CLUSTER` cases use the distributed DDL queue.
# Tag no-encrypted-storage: a Backup database cannot read the parts of a table on an encrypted disk.

# A `Backup` database resolves its destination again whenever it opens the backup, with no user. A re-pointed named
# collection or a forged `.backup` must not make it read other backups than the ones authorized at creation.

CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

db="${CLICKHOUSE_DATABASE}"
view="${db}_view"
user="user_${CLICKHOUSE_TEST_UNIQUE_NAME}"
nc="nc_${CLICKHOUSE_TEST_UNIQUE_NAME}"
s3="http://localhost:11111/test/${CLICKHOUSE_TEST_UNIQUE_NAME}"
base="File('${CLICKHOUSE_TEST_UNIQUE_NAME}/base')"
definition="File('${CLICKHOUSE_TEST_UNIQUE_NAME}/definition')"

function metadata() { echo "s3('${s3}/$1/.backup', 'test', 'testtest', 'LineAsString')"; }

# The table definition (comment 'base') of `incremental` is read from `base`, which the user cannot read.
# `incremental_over_full` is an incremental backup over `full`, which the user can read.
# `full`, `other` and `forged` are full backups the user can read, with the comments 'full', 'other' and 'forged',
# and with 2, 3 and 4 rows.
${CLICKHOUSE_CLIENT} -m -q "
DROP USER IF EXISTS ${user};
DROP NAMED COLLECTION IF EXISTS ${nc};
CREATE USER ${user} IDENTIFIED WITH no_password;
GRANT CREATE DATABASE, DROP DATABASE ON ${view}.* TO ${user};
GRANT CREATE DATABASE ON ${db}_wrong.* TO ${user};
GRANT CREATE DATABASE ON ${db}_on_cluster.* TO ${user};
GRANT CLUSTER ON *.* TO ${user};
GRANT TABLE ENGINE ON *.* TO ${user};
GRANT READ ON S3 TO ${user};
GRANT NAMED COLLECTION, ALTER NAMED COLLECTION ON ${nc} TO ${user};
CREATE NAMED COLLECTION ${nc} AS url = '${s3}/full', access_key_id = 'test', secret_access_key = 'testtest';
CREATE TABLE ${db}.t (x UInt64) ENGINE = MergeTree ORDER BY x COMMENT 'base';
INSERT INTO ${db}.t VALUES (7);
BACKUP TABLE ${db}.t TO ${base} FORMAT Null;
BACKUP TABLE ${db}.t TO S3('${s3}/incremental', 'test', 'testtest') SETTINGS base_backup = ${base} FORMAT Null;
ALTER TABLE ${db}.t MODIFY COMMENT 'full';
INSERT INTO ${db}.t VALUES (8);
BACKUP TABLE ${db}.t TO S3('${s3}/full', 'test', 'testtest') FORMAT Null;
BACKUP TABLE ${db}.t TO S3('${s3}/incremental_over_full', 'test', 'testtest') SETTINGS base_backup = S3('${s3}/full', 'test', 'testtest') FORMAT Null;
ALTER TABLE ${db}.t MODIFY COMMENT 'other';
INSERT INTO ${db}.t VALUES (9);
BACKUP TABLE ${db}.t TO S3('${s3}/other', 'test', 'testtest') FORMAT Null;
ALTER TABLE ${db}.t MODIFY COMMENT 'forged';
INSERT INTO ${db}.t VALUES (10);
BACKUP TABLE ${db}.t TO S3('${s3}/forged', 'test', 'testtest') FORMAT Null;
"

# Runs the query as `$1` and prints its error code, or the word `$2`.
function run()
{
    local output
    output=$(${CLICKHOUSE_CLIENT} --user "$1" -q "$3" 2>&1)
    if echo "${output}" | grep -q -E 'Code: [0-9]+'; then
        echo "${output}" | grep -o -m1 -E 'Code: [0-9]+'
    else
        echo "$2"
    fi
}

function comment() { ${CLICKHOUSE_CLIENT} -q "SELECT comment FROM system.tables WHERE database = '$1' AND name = 't'"; }
function show_create()
{
    ${CLICKHOUSE_CLIENT} -q "SHOW CREATE DATABASE $1 FORMAT TSVRaw" \
        | sed -E -e 's/[0-9a-f]{64}/<sha256>/g' -e "s/${nc}/nc/g" -e "s/${db}/db/g"
}
function repoint() { ${CLICKHOUSE_CLIENT} --user "${user}" -q "ALTER NAMED COLLECTION ${nc} SET url = '${s3}/$1'"; }
function reattach()
{
    ${CLICKHOUSE_CLIENT} --user "${user}" -q "DETACH DATABASE ${view}"
    run "${user}" attached "ATTACH DATABASE ${view}"
    comment "${view}"
    repoint full
    run "${user}" attached "ATTACH DATABASE ${view}"
}

echo '--- CREATE opens the backup and its base backups as the user'
repoint incremental
run "${user}" created "CREATE DATABASE ${view} ENGINE = Backup('${db}', S3(${nc}))"
repoint incremental_over_full
run "${user}" created "CREATE DATABASE ${view} ENGINE = Backup('${db}', S3(${nc}))"
show_create "${view}"
${CLICKHOUSE_CLIENT} --user "${user}" -q "DROP DATABASE ${view}"
repoint full

echo '--- the database stores the backups it was created over'
run "${user}" created "CREATE DATABASE ${view} ENGINE = Backup('${db}', S3(${nc}))"
show_create "${view}"
comment "${view}"

echo '--- re-pointed to an incremental backup whose base the user cannot read'
repoint incremental
reattach

echo '--- re-pointed to a backup whose metadata was written over to claim the UUID of the backup the database was created over'
full_uuid=$(${CLICKHOUSE_CLIENT} -q "SELECT extract(line, '<uuid>([^<]+)</uuid>') FROM $(metadata full) WHERE match(line, '<uuid>')")
content=$(${CLICKHOUSE_CLIENT} --param_uuid="${full_uuid}" -q "
    SELECT replaceRegexpOne(line, '<uuid>[^<]+</uuid>', concat('<uuid>', {uuid:String}, '</uuid>'))
    FROM $(metadata forged) FORMAT LineAsString")
${CLICKHOUSE_CLIENT} -q "INSERT INTO FUNCTION $(metadata forged) SETTINGS s3_truncate_on_insert = 1 FORMAT LineAsString" <<< "${content}"
repoint forged
reattach

echo '--- re-pointed to a backup whose metadata was written over to make it its own base backup'
cycle_uuid=$(${CLICKHOUSE_CLIENT} -q "SELECT extract(line, '<uuid>([^<]+)</uuid>') FROM $(metadata incremental_over_full) WHERE match(line, '<uuid>')")
content=$(${CLICKHOUSE_CLIENT} --param_uuid="${cycle_uuid}" -q "
    SELECT replaceRegexpOne(
        replaceRegexpOne(line, '(<base_backup>[^<]*/)full', '\\\\1incremental_over_full'),
        '<base_backup_uuid>[^<]+</base_backup_uuid>', concat('<base_backup_uuid>', {uuid:String}, '</base_backup_uuid>'))
    FROM $(metadata incremental_over_full) FORMAT LineAsString")
${CLICKHOUSE_CLIENT} -q "INSERT INTO FUNCTION $(metadata incremental_over_full) SETTINGS s3_truncate_on_insert = 1 FORMAT LineAsString" <<< "${content}"
repoint incremental_over_full
run "${user}" created "CREATE DATABASE ${db}_wrong ENGINE = Backup('${db}', S3(${nc}))"
reattach

echo '--- MODIFY COMMENT keeps the pin'
${CLICKHOUSE_CLIENT} -q "ALTER DATABASE ${view} MODIFY COMMENT 'commented'"
show_create "${view}"
repoint other
reattach
wrong_pin=$(printf '0%.0s' {1..64})
run default altered "ALTER DATABASE ${view} MODIFY SETTING backup_metadata_sha256 = '${wrong_pin}'"

echo '--- an explicit pin of other backups is refused'
run "${user}" created "CREATE DATABASE ${db}_wrong ENGINE = Backup('${db}', S3(${nc})) SETTINGS backup_metadata_sha256 = '${wrong_pin}'"
run "${user}" created "CREATE DATABASE ${db}_wrong ON CLUSTER test_shard_localhost ENGINE = Backup('${db}', S3(${nc}))
    SETTINGS backup_metadata_sha256 = '${wrong_pin}'"
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM system.distributed_ddl_queue WHERE query LIKE '%${db}_wrong%'"

echo '--- ON CLUSTER: the hosts, which run with no user, get the authorized backups in the query'
run "${user}" created "CREATE DATABASE ${db}_on_cluster ON CLUSTER test_shard_localhost ENGINE = Backup('${db}', S3(${nc})) FORMAT Null"
show_create "${db}_on_cluster"

echo '--- RESTORE of the definition opens only the pinned backups'
${CLICKHOUSE_CLIENT} -q "BACKUP DATABASE ${view} TO ${definition} FORMAT Null"
repoint other
run default restored "RESTORE DATABASE ${view} AS ${db}_restored FROM ${definition} FORMAT Null"
repoint full
run default restored "RESTORE DATABASE ${view} AS ${db}_restored FROM ${definition} FORMAT Null"
comment "${db}_restored"

echo '--- created again over another backup, the database reads it through the storage policy of the same name'
function storage_policy() { ${CLICKHOUSE_CLIENT} -q "SELECT storage_policy FROM system.tables WHERE database = '${view}' AND name = 't'"; }
policy=$(storage_policy)
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM ${view}.t"
${CLICKHOUSE_CLIENT} --user "${user}" -q "DROP DATABASE ${view}"
repoint other
run "${user}" created "CREATE DATABASE ${view} ENGINE = Backup('${db}', S3(${nc}))"
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM ${view}.t"
[ "$(storage_policy)" = "${policy}" ] && echo 'the same storage policy'

${CLICKHOUSE_CLIENT} -m -q "
DROP DATABASE IF EXISTS ${view};
DROP DATABASE IF EXISTS ${db}_wrong;
DROP DATABASE IF EXISTS ${db}_on_cluster;
DROP DATABASE IF EXISTS ${db}_restored;
DROP TABLE ${db}.t;
DROP NAMED COLLECTION ${nc};
DROP USER ${user};
"
