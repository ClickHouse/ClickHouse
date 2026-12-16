#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest
# no-fasttest: the fast test builds without the `S3` database engine.

# `DROP NAMED COLLECTION` refuses a collection that the stored definition of a database names, because the next
# server start replays that definition and fails to load the database without the collection.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

nc="nc_${CLICKHOUSE_TEST_UNIQUE_NAME}"
nc_s3="nc_s3_${CLICKHOUSE_TEST_UNIQUE_NAME}"
replicated="r_${CLICKHOUSE_TEST_UNIQUE_NAME}"
renamed="${replicated}_renamed"
attached="a_${CLICKHOUSE_TEST_UNIQUE_NAME}"
s3="s3_${CLICKHOUSE_TEST_UNIQUE_NAME}"
zk_path="/clickhouse/databases/${CLICKHOUSE_TEST_UNIQUE_NAME}"

# Chained, databases first, so that no database outlives its collection.
cleanup()
{
    ${CLICKHOUSE_CLIENT} -q "DROP DATABASE IF EXISTS $replicated SYNC" \
        && ${CLICKHOUSE_CLIENT} -q "DROP DATABASE IF EXISTS $renamed SYNC" \
        && ${CLICKHOUSE_CLIENT} -q "DROP DATABASE IF EXISTS $attached SYNC" \
        && ${CLICKHOUSE_CLIENT} -q "DROP DATABASE IF EXISTS $s3 SYNC" \
        && ${CLICKHOUSE_CLIENT} -q "DROP NAMED COLLECTION IF EXISTS $nc" \
        && ${CLICKHOUSE_CLIENT} -q "DROP NAMED COLLECTION IF EXISTS $nc_s3"
}
trap cleanup EXIT

# Prints the outcome of the drop and the databases that the error names, without the unique suffix.
try_drop()
{
    local label="$1" collection="$2" out
    if out=$(${CLICKHOUSE_CLIENT} -q "DROP NAMED COLLECTION $collection" 2>&1); then
        echo "$label: dropped"
    else
        echo "$label: $(grep -oE 'NAMED_COLLECTION_[A-Z_]+' <<< "$out" | head -1)" \
            "$(grep -oE 'is used by databases: [^ ]+' <<< "$out" | head -1 | sed -e "s/_${CLICKHOUSE_TEST_UNIQUE_NAME}/_X/g" -e 's/\.$//')"
    fi
}

${CLICKHOUSE_CLIENT} -q "CREATE NAMED COLLECTION $nc AS cluster_username = 'default', cluster_password = ''"
${CLICKHOUSE_CLIENT} -q "CREATE DATABASE $replicated ENGINE = Replicated('$zk_path/r', 's', 'r') SETTINGS collection_name = '$nc'"
try_drop "replicated" "$nc"

${CLICKHOUSE_CLIENT} -q "RENAME DATABASE $replicated TO $renamed"
try_drop "renamed" "$nc"

# The shape of a database that the AST fuzzer of the stress tests copies: attached, but not started, because its
# replica does not exist in Keeper (the server logs a warning about it).
${CLICKHOUSE_CLIENT} --send_logs_level=error -q "ATTACH DATABASE $attached UUID '$(${CLICKHOUSE_CLIENT} -q 'SELECT generateUUIDv4()')' ENGINE = Replicated('$zk_path/absent', 's', 'r') SETTINGS collection_name = '$nc'"
${CLICKHOUSE_CLIENT} -q "DROP DATABASE $renamed SYNC"
try_drop "attached" "$nc"

# A collection in the engine arguments, which only the stored definition keeps.
${CLICKHOUSE_CLIENT} -q "CREATE NAMED COLLECTION $nc_s3 AS url = 'http://localhost:11111/test/'"
${CLICKHOUSE_CLIENT} -q "CREATE DATABASE $s3 ENGINE = S3($nc_s3)"
try_drop "s3" "$nc_s3"
${CLICKHOUSE_CLIENT} -q "DETACH DATABASE $s3"
try_drop "detached" "$nc_s3"
# Without the fix the drop succeeds: create the collection again, so that the database can be attached back and dropped.
${CLICKHOUSE_CLIENT} -q "CREATE NAMED COLLECTION IF NOT EXISTS $nc_s3 AS url = 'http://localhost:11111/test/'"
${CLICKHOUSE_CLIENT} -q "ATTACH DATABASE $s3"

${CLICKHOUSE_CLIENT} -q "DROP DATABASE $attached SYNC"
${CLICKHOUSE_CLIENT} -q "DROP DATABASE $s3 SYNC"
try_drop "replicated after drop database" "$nc"
try_drop "s3 after drop database" "$nc_s3"
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM system.named_collections WHERE name IN ('$nc', '$nc_s3')"
