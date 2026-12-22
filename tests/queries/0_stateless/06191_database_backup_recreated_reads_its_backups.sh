#!/usr/bin/env bash
# Tags: no-fasttest, no-encrypted-storage
# Tag no-fasttest: requires S3.
# Tag no-encrypted-storage: a Backup database cannot read the parts of a table on an encrypted disk.

# A `Backup` database created again under the same name over other backups reads those backups, not what the caches of
# parts kept from the backups an earlier database with that name read. Both backups hold a part `all_1_1_0` of a table
# `t` with other data, so the tables of both databases have the same relative paths. The last case keeps the form with the
# `url` of a named collection overridden in the destination, which must select the backup as well.

CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

db="${CLICKHOUSE_DATABASE}"
nc="nc_${CLICKHOUSE_TEST_UNIQUE_NAME}"
s3="http://localhost:11111/test/${CLICKHOUSE_TEST_UNIQUE_NAME}"
table_definition="(x UInt64, s String, INDEX idx s TYPE text(tokenizer = splitByNonAlpha)) ENGINE = MergeTree ORDER BY x SETTINGS index_granularity = 2, min_bytes_for_wide_part = 0"

${CLICKHOUSE_CLIENT} -m -q "
DROP NAMED COLLECTION IF EXISTS ${nc};
CREATE TABLE ${db}.t ${table_definition};
INSERT INTO ${db}.t SELECT number, 'apple' FROM numbers(10);
SELECT 'parts of a', groupArray(name) FROM system.parts WHERE database = '${db}' AND table = 't' AND active;
BACKUP TABLE ${db}.t TO S3('${s3}/a', 'test', 'testtest') FORMAT Null;
DROP TABLE ${db}.t SYNC;
CREATE TABLE ${db}.t ${table_definition};
INSERT INTO ${db}.t SELECT 1000 + number, 'banana' FROM numbers(1000);
SELECT 'parts of b', groupArray(name) FROM system.parts WHERE database = '${db}' AND table = 't' AND active;
BACKUP TABLE ${db}.t TO S3('${s3}/b', 'test', 'testtest') FORMAT Null;
CREATE NAMED COLLECTION ${nc} AS url = '${s3}/a', access_key_id = 'test', secret_access_key = 'testtest';
"

# Reads through the uncompressed cache and through the text index caches, each query on its own, so that an error in one
# does not skip the others.
function read_backups()
{
    ${CLICKHOUSE_CLIENT} -q "SELECT arraySort(groupArray(x)) FROM (SELECT x FROM $1.t ORDER BY x LIMIT 4) SETTINGS use_uncompressed_cache = 1"
    ${CLICKHOUSE_CLIENT} -q "SELECT sum(x), sum(cityHash64(x)) FROM $1.t SETTINGS use_uncompressed_cache = 1"
    ${CLICKHOUSE_CLIENT} -q "SELECT 'apple', count() FROM $1.t WHERE hasAnyTokens(s, ['apple'])"
    ${CLICKHOUSE_CLIENT} -q "SELECT 'banana', count() FROM $1.t WHERE hasAnyTokens(s, ['banana'])"
}

echo '--- created again over another locator'
view="${db}_literal"
${CLICKHOUSE_CLIENT} -q "CREATE DATABASE ${view} ENGINE = Backup('${db}', S3('${s3}/a', 'test', 'testtest'))"
read_backups "${view}"
${CLICKHOUSE_CLIENT} -q "DROP DATABASE ${view}"
${CLICKHOUSE_CLIENT} -q "CREATE DATABASE ${view} ENGINE = Backup('${db}', S3('${s3}/b', 'test', 'testtest'))"
read_backups "${view}"
${CLICKHOUSE_CLIENT} -q "DROP DATABASE ${view}"

echo '--- created again over the same named collection, re-pointed'
view="${db}_named_collection"
${CLICKHOUSE_CLIENT} -q "CREATE DATABASE ${view} ENGINE = Backup('${db}', S3(${nc}))"
read_backups "${view}"
${CLICKHOUSE_CLIENT} -q "DROP DATABASE ${view}"
${CLICKHOUSE_CLIENT} -q "ALTER NAMED COLLECTION ${nc} SET url = '${s3}/b'"
${CLICKHOUSE_CLIENT} -q "CREATE DATABASE ${view} ENGINE = Backup('${db}', S3(${nc}))"
read_backups "${view}"
${CLICKHOUSE_CLIENT} -q "DROP DATABASE ${view}"

echo '--- created again with the url of the named collection overridden'
view="${db}_override"
${CLICKHOUSE_CLIENT} -q "CREATE DATABASE ${view} ENGINE = Backup('${db}', S3(${nc}, url = '${s3}/a'))"
read_backups "${view}"
${CLICKHOUSE_CLIENT} -q "DROP DATABASE ${view}"
${CLICKHOUSE_CLIENT} -q "CREATE DATABASE ${view} ENGINE = Backup('${db}', S3(${nc}, url = '${s3}/b'))"
read_backups "${view}"
${CLICKHOUSE_CLIENT} -q "DROP DATABASE ${view}"

${CLICKHOUSE_CLIENT} -q "DROP NAMED COLLECTION ${nc}"
