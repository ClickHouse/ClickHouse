#!/usr/bin/env bash
# Tags: zookeeper

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e

db="db_${CLICKHOUSE_TEST_UNIQUE_NAME}"
nc="nc_${CLICKHOUSE_TEST_UNIQUE_NAME}"

cleanup()
{
    ${CLICKHOUSE_CLIENT} -q "DROP DATABASE IF EXISTS $db SYNC; DROP NAMED COLLECTION IF EXISTS $nc"
}
trap cleanup EXIT
cleanup

# With `distributed_ddl_use_initial_user_and_roles = 0`, the DDL worker needs the collection named by `url`.
# The explicit structure avoids contacting the URL for schema inference.
${CLICKHOUSE_CLIENT} --distributed_ddl_output_mode=none -q "
    CREATE DATABASE $db ENGINE = Atomic;
    CREATE NAMED COLLECTION $nc AS url = 'http://127.0.0.1:1/data.csv', format = 'CSV', structure = 'x UInt8';
    CREATE TABLE $db.t ON CLUSTER test_shard_localhost AS url($nc);
    SELECT name, type FROM system.columns WHERE database = '$db' AND table = 't'"
