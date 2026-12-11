#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: needs the `encrypted` disk, which requires SSL, and the `s3` disk type.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The stress test fuzzes DDL and ignores some DROPs: a `__fuzz_N` copy or an undropped table would name the disks
# and policies used below, and the server could not start again.
CLICKHOUSE_CLIENT="${CLICKHOUSE_CLIENT} --ast_fuzzer_any_query=0 --ignore_drop_queries_probability=0"

# The stress test can also stop the test anywhere, so the tables live in a Memory database: the next server start loads
# none of them.
${CLICKHOUSE_CLIENT} -q "DROP DATABASE IF EXISTS ${CLICKHOUSE_DATABASE_1}; CREATE DATABASE ${CLICKHOUSE_DATABASE_1} ENGINE = Memory" || exit 1
CLICKHOUSE_CLIENT=${CLICKHOUSE_CLIENT/--database=$CLICKHOUSE_DATABASE/--database=$CLICKHOUSE_DATABASE_1}

# A session without `s3_allow_server_credentials_in_user_queries` may not wrap, by name, a disk that a session with it
# created with the server's own credentials, nor a wrapper of such a disk. A disk of the type `s3` without credentials
# counts as a disk that may use server credentials; here its `object_storage_type` makes it a local one, so no object
# storage is needed. The disks are under `custom_local_disks_base_directory`, and so is the metadata of that disk: an
# `encrypted` disk may wrap a local disk only there, and the default place of the metadata is under the path of the
# server. A disk is released when the last table using it is dropped, so the tables defining the disks that are named
# later are kept until the end, and dropped before the test ends: a table naming a disk of another table could not be
# loaded after a restart. The other tables are dropped right away.

KEY="1234567812345678"
SERVER_DISK="server_${CLICKHOUSE_DATABASE}"
WRAPPER_DISK="wrapper_${CLICKHOUSE_DATABASE}"
PLAIN_DISK="plain_${CLICKHOUSE_DATABASE}"

run()
{
    local out
    if out=$(${CLICKHOUSE_CLIENT} "$@" 2>&1); then echo "OK"; else echo "$out" | grep -oE '\([A-Z_]+\)' | head -1; fi
    ${CLICKHOUSE_CLIENT} -q "DROP TABLE IF EXISTS created SYNC"
}
create() { echo "CREATE TABLE $1 (x UInt8) ENGINE = MergeTree ORDER BY x SETTINGS disk = $2"; }
wrap() { echo "disk(type = encrypted, disk = '$1', path = '$2/', key = '${KEY}')"; }

OPT_IN="--s3_allow_server_credentials_in_user_queries=1"
local_disk() { echo "disk(type = local, path = '${CLICKHOUSE_DISKS_FILES}/${CLICKHOUSE_TEST_UNIQUE_NAME}_$1/')"; }
SERVER_DISK_DEFINITION="disk(name = '${SERVER_DISK}', type = s3, object_storage_type = local_blob_storage, path = '${CLICKHOUSE_DISKS_FILES}/${CLICKHOUSE_TEST_UNIQUE_NAME}_server/', metadata_path = '${CLICKHOUSE_DISKS_FILES}/${CLICKHOUSE_TEST_UNIQUE_NAME}_server_metadata/')"

echo "without the opt-in: create a disk with server credentials: $(run -q "$(create created "${SERVER_DISK_DEFINITION}")")"
echo "with the opt-in: create a disk with server credentials: $(run ${OPT_IN} -q "$(create t_server "${SERVER_DISK_DEFINITION}")")"
echo "with the opt-in: wrap it: $(run ${OPT_IN} -q "$(create t_wrapper "disk(name = '${WRAPPER_DISK}', type = encrypted, disk = '${SERVER_DISK}', path = 'wrapper/', key = '${KEY}')")")"
echo "with the opt-in: create a disk without server credentials: $(run ${OPT_IN} -q "$(create t_plain "disk(name = '${PLAIN_DISK}', type = encrypted, disk = $(local_disk plain), path = 'encrypted/', key = '${KEY}')")")"

echo "without the opt-in: wrap the disk with server credentials: $(run -q "$(create created "$(wrap "${SERVER_DISK}" t1)")")"
echo "without the opt-in: wrap its wrapper: $(run -q "$(create created "$(wrap "${WRAPPER_DISK}" t2)")")"
echo "without the opt-in: wrap the disk without server credentials: $(run -q "$(create created "$(wrap "${PLAIN_DISK}" t3)")")"
echo "with the opt-in: wrap the disk with server credentials: $(run ${OPT_IN} -q "$(create created "$(wrap "${SERVER_DISK}" t4)")")"

# A table on a disk gets the storage policy `__<disk>`, which names the disk as well.
echo "without the opt-in: the storage policy of the disk with server credentials: $(run -q "CREATE TABLE created (x UInt8) ENGINE = MergeTree ORDER BY x SETTINGS storage_policy = '__${SERVER_DISK}'")"
echo "without the opt-in: the storage policy of the disk without server credentials: $(run -q "CREATE TABLE created (x UInt8) ENGINE = MergeTree ORDER BY x SETTINGS storage_policy = '__${PLAIN_DISK}'")"
echo "without the opt-in: change to the storage policy of the disk with server credentials: $(run -q "CREATE TABLE created (x UInt8) ENGINE = MergeTree ORDER BY x SETTINGS storage_policy = '__${PLAIN_DISK}'; ALTER TABLE created MODIFY SETTING storage_policy = '__${SERVER_DISK}'")"

# A table that already has the policy can still be altered otherwise.
echo "with the opt-in: the storage policy of the disk with server credentials: $(run ${OPT_IN} -q "CREATE TABLE t_policy (x UInt8) ENGINE = MergeTree ORDER BY x SETTINGS storage_policy = '__${SERVER_DISK}'")"
echo "without the opt-in: alter that table otherwise: $(run -q "ALTER TABLE t_policy ADD COLUMN y UInt8")"
echo "without the opt-in: change another setting of that table: $(run -q "ALTER TABLE t_policy MODIFY SETTING parts_to_throw_insert = 500")"
${CLICKHOUSE_CLIENT} -q "DROP TABLE t_policy SYNC"

# Other engines name a disk or a storage policy as well.
echo "without the opt-in: Log on the disk with server credentials: $(run -q "CREATE TABLE created (x UInt8) ENGINE = Log SETTINGS disk = '${SERVER_DISK}'")"
echo "without the opt-in: StripeLog on its storage policy: $(run -q "CREATE TABLE created (x UInt8) ENGINE = StripeLog SETTINGS storage_policy = '__${SERVER_DISK}'")"
echo "without the opt-in: Set on the disk: $(run -q "CREATE TABLE created (x UInt8) ENGINE = Set SETTINGS disk = '${SERVER_DISK}'")"
echo "without the opt-in: Join on the disk: $(run -q "CREATE TABLE created (x UInt8) ENGINE = Join(ANY, LEFT, x) SETTINGS disk = '${SERVER_DISK}'")"
echo "without the opt-in: Distributed on its storage policy: $(run -q "CREATE TABLE created (x UInt8) ENGINE = Distributed('test_shard_localhost', currentDatabase(), t_plain, rand(), '__${SERVER_DISK}')")"
echo "without the opt-in: Log on the disk without server credentials: $(run -q "CREATE TABLE created (x UInt8) ENGINE = Log SETTINGS disk = '${PLAIN_DISK}'")"

${CLICKHOUSE_CLIENT} -q "DROP TABLE t_wrapper SYNC; DROP TABLE t_server SYNC; DROP TABLE t_plain SYNC"
${CLICKHOUSE_CLIENT} -q "DROP DATABASE ${CLICKHOUSE_DATABASE_1}"
