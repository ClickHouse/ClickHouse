#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the Paimon engine is built only with Avro

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# system.background_schedule_pool lists the metadata refresh task of a Paimon table only to users who may SHOW it.

hid="${CLICKHOUSE_DATABASE}_hid"
user_p="user_p_${CLICKHOUSE_DATABASE}"
DATA_DIR="${CLICKHOUSE_USER_FILES_UNIQUE}"

cleanup()
{
    ${CLICKHOUSE_CLIENT} --query "
        DROP USER IF EXISTS ${user_p};
        DROP DATABASE IF EXISTS ${hid};
    "
    rm -rf "${DATA_DIR}"
}

trap cleanup EXIT
cleanup

mkdir -p "${DATA_DIR}"
cp -r "${CUR_DIR}/data_minio/paimon_no_partition/" "${DATA_DIR}/"

${CLICKHOUSE_CLIENT} --enable_time_time64_type=1 --session_timezone="UTC" --query "
    CREATE DATABASE ${hid} ENGINE = Atomic;
    SET enable_paimon_storage_engine = 1;
    CREATE TABLE ${hid}.p ENGINE = PaimonLocal('${DATA_DIR}/paimon_no_partition') SETTINGS paimon_metadata_refresh_interval_sec = 3600;
    SELECT count() FROM ${hid}.p FORMAT Null;

    CREATE USER ${user_p};
    GRANT SELECT ON system.background_schedule_pool TO ${user_p};
"

# The task's log_name holds the table path, which holds the unique name of this run.
${CLICKHOUSE_CLIENT} --user "${user_p}" --query "
    SELECT count() FROM system.background_schedule_pool WHERE log_name LIKE '%${CLICKHOUSE_TEST_UNIQUE_NAME}%';
"
${CLICKHOUSE_CLIENT} --query "
    SELECT count() > 0 FROM system.background_schedule_pool WHERE log_name LIKE '%${CLICKHOUSE_TEST_UNIQUE_NAME}%';
"
