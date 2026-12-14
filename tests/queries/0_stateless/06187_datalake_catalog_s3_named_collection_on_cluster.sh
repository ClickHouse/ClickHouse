#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest
# Tag zookeeper: `ON CLUSTER` uses the distributed DDL queue.
# Tag no-fasttest: `DataLakeCatalog` requires Avro and Parquet.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
set -e

# The initiator must check both collection grants and the worker must receive both of them.
# A full-definition `ATTACH` and a `RESTORE` defer the connection to the REST catalog.
db="${CLICKHOUSE_DATABASE}_datalake_cluster"
nc="nc_${CLICKHOUSE_TEST_UNIQUE_NAME}"
user="user_${CLICKHOUSE_TEST_UNIQUE_NAME}"
backup="Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}')"
definition="ENGINE = DataLakeCatalog('http://127.0.0.1:1/catalog', $nc) SETTINGS catalog_type = 'rest', warehouse = 'demo'"
attach="ATTACH DATABASE $db ON CLUSTER test_shard_localhost $definition FORMAT Null"
restore="RESTORE DATABASE $db ON CLUSTER test_shard_localhost FROM $backup SETTINGS restore_replace_external_engines_to_null = 0 FORMAT Null"
client="$CLICKHOUSE_CLIENT --ast_fuzzer_runs 0 --allow_database_iceberg 1 --distributed_ddl_output_mode throw"

cleanup()
{
    $client -m -q "
        DROP DATABASE IF EXISTS $db SYNC;
        DROP NAMED COLLECTION IF EXISTS $nc;
        DROP USER IF EXISTS $user;"
}
trap cleanup EXIT
cleanup

# `test_shard_localhost` runs on this server. The backup contains just the database definition.
$client -m -q "
    CREATE NAMED COLLECTION $nc AS access_key_id = 'key', secret_access_key = 'secret';
    ATTACH DATABASE $db $definition;
    BACKUP DATABASE $db TO $backup FORMAT Null;
    DROP DATABASE $db SYNC;
    CREATE USER $user;
    GRANT CREATE DATABASE ON $db.* TO $user;
    GRANT TABLE ENGINE ON * TO $user;
    GRANT CLUSTER ON *.* TO $user;
    GRANT READ ON DISK TO $user;
    GRANT SHOW NAMED COLLECTIONS SECRETS ON $nc TO $user;"

check_denied()
{
    local query=$1 missing_grant=$2 error
    if error=$($client --user "$user" -q "$query" 2>&1); then
        echo "Unexpected success: $query"
        return 1
    fi
    # `RESTORE` may report both rights in a single grant and list the missing one separately.
    if [[ "$error" != *"ACCESS_DENIED"* || ( "$error" != *"grant $missing_grant ON"* && "$error" != *"Missing permissions: $missing_grant ON"* ) ]]; then
        echo "$error"
        return 1
    fi
    echo "${query%% *} requires $missing_grant"
}

# In the three-argument form the identifier is a user name, even without quotes.
$client --user "$user" -q "
    ATTACH DATABASE $db ON CLUSTER test_shard_localhost
    ENGINE = DataLakeCatalog('http://127.0.0.1:1/catalog', legacy_user, 'password')
    SETTINGS catalog_type = 'rest', warehouse = 'demo' FORMAT Null"
$client -q "DROP DATABASE $db SYNC"

check_denied "$attach" "NAMED COLLECTION"
check_denied "$restore" "NAMED COLLECTION"
$client -m -q "
    REVOKE SHOW NAMED COLLECTIONS SECRETS ON $nc FROM $user;
    GRANT NAMED COLLECTION ON $nc TO $user;"
check_denied "$attach" "SHOW NAMED COLLECTIONS SECRETS"
check_denied "$restore" "SHOW NAMED COLLECTIONS SECRETS"

$client -q "GRANT SHOW NAMED COLLECTIONS SECRETS ON $nc TO $user"
for query in "$attach" "$restore"; do
    $client --user "$user" -q "$query"
    $client -q "SELECT engine FROM system.databases WHERE name = '$db'"
    $client -q "DROP DATABASE $db SYNC"
done
