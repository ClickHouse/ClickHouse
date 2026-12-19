#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: needs MinIO

# A `Log`, `StripeLog`, `Set` or `Join` table bound by name to a custom disk needs the grant of the source the disk
# stores data in, like a table that defines the disk.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

USER_NAME="u_06134_${CLICKHOUSE_DATABASE}"
DISK_NAME="06134_${CLICKHOUSE_DATABASE}"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS ${USER_NAME}"
}
trap cleanup EXIT
cleanup

$CLICKHOUSE_CLIENT -m -q "
    CREATE TABLE t_src (id UInt64) ENGINE = MergeTree ORDER BY id
    SETTINGS disk = disk(name = '${DISK_NAME}', type = object_storage, object_storage_type = s3,
        endpoint = 'http://localhost:11111/test/06134_${CLICKHOUSE_DATABASE}/', access_key_id = clickhouse,
        secret_access_key = clickhouse);
    CREATE USER ${USER_NAME} IDENTIFIED WITH no_password;
    GRANT CREATE TABLE, DROP TABLE ON ${CLICKHOUSE_DATABASE}.* TO ${USER_NAME};
    GRANT TABLE ENGINE ON Log, TABLE ENGINE ON StripeLog, TABLE ENGINE ON Set, TABLE ENGINE ON Join TO ${USER_NAME};"

ENGINES=("Log" "StripeLog" "Set" "Join(ANY, LEFT, id)")

for GRANTED in 0 1; do
    echo "S3 granted: ${GRANTED}"
    for ENGINE in "${ENGINES[@]}"; do
        $CLICKHOUSE_CLIENT --user "${USER_NAME}" -q "
            CREATE TABLE ${CLICKHOUSE_DATABASE}.t_named (id UInt64) ENGINE = ${ENGINE} SETTINGS disk = '${DISK_NAME}'" 2>&1 \
            | grep -o -m1 -E "necessary to have the grant [^.:]*" | grep . || echo "allowed"
        $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS t_named SYNC"
    done
    $CLICKHOUSE_CLIENT -q "GRANT READ, WRITE ON S3 TO ${USER_NAME}"
done

$CLICKHOUSE_CLIENT -q "DROP TABLE t_src SYNC"
