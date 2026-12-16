#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh


# `RESTORE` of a dictionary whose source names a named collection needs the grant of that collection, as `CREATE` does.

db=${CLICKHOUSE_DATABASE}
user="user_${CLICKHOUSE_TEST_UNIQUE_NAME}"
collection="collection_${CLICKHOUSE_TEST_UNIQUE_NAME}"
backup="Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}')"

${CLICKHOUSE_CLIENT} <<EOL
DROP USER IF EXISTS $user;
DROP NAMED COLLECTION IF EXISTS $collection;
CREATE NAMED COLLECTION $collection AS url = 'http://127.0.0.1:1/', format = 'TSV';
CREATE DICTIONARY $db.dict (id UInt64, value UInt64) PRIMARY KEY id SOURCE(HTTP(NAME $collection)) LAYOUT(FLAT()) LIFETIME(0);
BACKUP TABLE $db.dict TO $backup FORMAT Null;
CREATE USER $user;
GRANT CREATE DICTIONARY, SHOW DICTIONARIES ON $db.* TO $user;
GRANT READ ON DISK TO $user;
EOL

${CLICKHOUSE_CLIENT} --user "$user" -q "CREATE DICTIONARY $db.created (id UInt64, value UInt64) PRIMARY KEY id SOURCE(HTTP(NAME $collection)) LAYOUT(FLAT()) LIFETIME(0)" 2>&1 \
    | grep -o -m1 "ACCESS_DENIED"
${CLICKHOUSE_CLIENT} --user "$user" -q "RESTORE TABLE $db.dict AS $db.restored FROM $backup FORMAT Null" 2>&1 | grep -o -m1 "ACCESS_DENIED"
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM system.dictionaries WHERE database = '$db' AND name IN ('created', 'restored')"

# A source replaced by `NULL` uses no collection.
${CLICKHOUSE_CLIENT} --user "$user" -q "RESTORE TABLE $db.dict AS $db.null_source FROM $backup SETTINGS restore_replace_external_dictionary_source_to_null = 1, allow_different_table_def = 1 FORMAT Null"
${CLICKHOUSE_CLIENT} -q "SELECT create_table_query LIKE '%SOURCE(NULL())%' FROM system.tables WHERE database = '$db' AND name = 'null_source'"
${CLICKHOUSE_CLIENT} -q "DROP DICTIONARY IF EXISTS $db.null_source"

${CLICKHOUSE_CLIENT} -q "GRANT NAMED COLLECTION ON $collection TO $user"
${CLICKHOUSE_CLIENT} --user "$user" -q "RESTORE TABLE $db.dict AS $db.restored FROM $backup FORMAT Null"
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM system.dictionaries WHERE database = '$db' AND name = 'restored'"

${CLICKHOUSE_CLIENT} -q "DROP DICTIONARY IF EXISTS $db.restored"
${CLICKHOUSE_CLIENT} -q "DROP DICTIONARY IF EXISTS $db.dict"
${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS $user"
${CLICKHOUSE_CLIENT} -q "DROP NAMED COLLECTION IF EXISTS $collection"
