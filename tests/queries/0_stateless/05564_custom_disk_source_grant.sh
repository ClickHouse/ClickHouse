#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database, no-shared-merge-tree
# Tag no-fasttest: needs MinIO
# Tag no-replicated-database: ON CLUSTER arms, and arms that create databases
# Tag no-shared-merge-tree: a database metadata disk, as in 05099_create_database_with_inline_disk

# A table or a database on a disk defined in SQL needs the grant of the source the disk stores data in,
# like the table functions do.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The stress test keeps the test's database for its restart, and `t_05564_n_src` names a policy that only the disk of
# `t_05564_r` defines, so the tables live in a Memory database; the fuzzer is off so it copies none of them elsewhere.
DB="${CLICKHOUSE_DATABASE_1}"
CLICKHOUSE_CLIENT="${CLICKHOUSE_CLIENT} --ast_fuzzer_any_query=0"
USER_NAME="u_05564_${DB}"
OTHER_DB="${DB}_05564_e"
REPLICATED_DB="${DB}_05564_l"
BACKUP="Disk('backups', '05564_${CLICKHOUSE_TEST_UNIQUE_NAME}')"

function s3_disk()
{
    echo "disk(name = '05564_$1_${DB}', type = object_storage, object_storage_type = s3,
        endpoint = 'http://localhost:11111/test/05564_${DB}/$1/', access_key_id = clickhouse, secret_access_key = clickhouse)"
}

# Runs the statement as the user and prints the grant it lacks, or `allowed` if no grant is missing.
function as_user()
{
    $CLICKHOUSE_CLIENT --user "${USER_NAME}" "${@:2}" -q "$1" 2>&1 \
        | grep -o -m1 -E "Not enough privileges. To execute this query, it's necessary to have the grant [^.:]*" \
        | sed -E 's/.*necessary to have the grant //' \
        | grep . || echo "allowed"
}

function cleanup()
{
    $CLICKHOUSE_CLIENT -m -q "
        DROP DATABASE IF EXISTS ${OTHER_DB} SYNC;
        DROP DATABASE IF EXISTS ${REPLICATED_DB} SYNC;
        DROP USER IF EXISTS ${USER_NAME};
        DROP DATABASE IF EXISTS ${DB} SYNC;"
}
trap cleanup EXIT
cleanup
${CLICKHOUSE_CLIENT} -q "CREATE DATABASE ${DB} ENGINE = Memory" || exit 1
CLICKHOUSE_CLIENT=${CLICKHOUSE_CLIENT/--database=$CLICKHOUSE_DATABASE/--database=$CLICKHOUSE_DATABASE_1}

$CLICKHOUSE_CLIENT -m -q "
    CREATE USER ${USER_NAME} IDENTIFIED WITH no_password;
    GRANT CREATE TABLE, ALTER SETTINGS, SELECT, INSERT, DROP TABLE ON ${DB}.* TO ${USER_NAME};
    GRANT TABLE ENGINE ON MergeTree TO ${USER_NAME};"

TABLE="(id UInt64) ENGINE = MergeTree ORDER BY id"

echo "A: s3 disk"
as_user "CREATE TABLE t_05564_a ${TABLE} SETTINGS disk = $(s3_disk a)"
$CLICKHOUSE_CLIENT -q "EXISTS TABLE t_05564_a"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.disks WHERE name = '05564_a_${DB}'"

echo "K: refused before the endpoint is contacted"
as_user "CREATE TABLE t_05564_k ${TABLE} SETTINGS disk = disk(name = '05564_k_${DB}', type = object_storage,
    object_storage_type = s3, endpoint = 'http://localhost:11111/05564-missing-bucket/${DB}/', access_key_id = clickhouse,
    secret_access_key = clickhouse)"

echo "B: s3 disk inside a cache disk"
as_user "CREATE TABLE t_05564_b ${TABLE} SETTINGS disk = disk(name = '05564_b_cache_${DB}', type = cache,
    max_size = '100Ki', max_file_segment_size = '32Ki', boundary_alignment = '32Ki', path = '05564_b_${DB}', disk = $(s3_disk b))"
$CLICKHOUSE_CLIENT -q "EXISTS TABLE t_05564_b"

echo "H: local disk"
as_user "CREATE TABLE t_05564_c ${TABLE} SETTINGS disk = disk(type = local, path = '${CLICKHOUSE_DISKS_FILES}/05564_c_${DB}/')"
$CLICKHOUSE_CLIENT -q "EXISTS TABLE t_05564_c"

echo "C: ALTER to an s3 disk"
as_user "ALTER TABLE t_05564_c MODIFY SETTING disk = $(s3_disk c)"

echo "D: ON CLUSTER"
$CLICKHOUSE_CLIENT -q "GRANT CLUSTER ON *.* TO ${USER_NAME}"
as_user "CREATE TABLE ${DB}.t_05564_d ON CLUSTER test_shard_localhost ${TABLE} SETTINGS disk = $(s3_disk d)" \
    --distributed_ddl_output_mode=none
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.disks WHERE name = '05564_d_${DB}'"

echo "E: database metadata disk"
$CLICKHOUSE_CLIENT -q "GRANT CREATE DATABASE ON ${OTHER_DB}.* TO ${USER_NAME}"
as_user "CREATE DATABASE ${OTHER_DB} SETTINGS disk = $(s3_disk e)"
$CLICKHOUSE_CLIENT -q "EXISTS DATABASE ${OTHER_DB}"

echo "F: projection settings do not build a disk"
$CLICKHOUSE_CLIENT -q "ALTER TABLE t_05564_c ADD PROJECTION p (SELECT id ORDER BY id) WITH SETTINGS (disk = $(s3_disk f))" 2>&1 \
    | grep -o -m1 -F 'BAD_ARGUMENTS'
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.disks WHERE name = '05564_f_${DB}'"

echo "J: cache over a configured disk"
as_user "CREATE TABLE t_05564_j ${TABLE} SETTINGS disk = disk(name = '05564_j_${DB}', type = cache,
    max_size = '100Ki', max_file_segment_size = '32Ki', boundary_alignment = '32Ki', path = '05564_j_${DB}', disk = s3_disk)"
$CLICKHOUSE_CLIENT -q "EXISTS TABLE t_05564_j"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.disks WHERE name = '05564_j_${DB}'"

echo "M: the source of each backend type"
as_user "CREATE TABLE t_05564_m1 ${TABLE} SETTINGS disk = disk(name = '05564_m1_${DB}', type = object_storage,
    object_storage_type = azure_blob_storage, endpoint = 'http://localhost:10000/devstoreaccount1/cont-05564/${DB}',
    account_name = 'devstoreaccount1',
    account_key = 'Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==')"
as_user "CREATE TABLE t_05564_m2 ${TABLE} SETTINGS disk = disk(name = '05564_m2_${DB}', type = web,
    endpoint = 'http://localhost:11111/test/05564_${DB}/m2/')"
as_user "CREATE TABLE t_05564_m3 ${TABLE} SETTINGS disk = disk(name = '05564_m3_${DB}', type = object_storage,
    object_storage_type = local_blob_storage, path = '${CLICKHOUSE_DISKS_FILES}/05564_m3_${DB}/')"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.disks WHERE name IN ('05564_m1_${DB}', '05564_m2_${DB}')"
$CLICKHOUSE_CLIENT -q "EXISTS TABLE t_05564_m3"

echo "L: Replicated database"
$CLICKHOUSE_CLIENT -m -q "
    CREATE DATABASE ${REPLICATED_DB} ENGINE = Replicated('/test/05564/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/${REPLICATED_DB}', 's1', 'r1');
    GRANT CREATE TABLE ON ${REPLICATED_DB}.* TO ${USER_NAME};
    GRANT TABLE ENGINE ON ReplicatedMergeTree TO ${USER_NAME};"
as_user "CREATE TABLE ${REPLICATED_DB}.t_05564_l ${TABLE} SETTINGS disk = $(s3_disk l)" --distributed_ddl_output_mode=none
$CLICKHOUSE_CLIENT -q "EXISTS TABLE ${REPLICATED_DB}.t_05564_l"

echo "R: RESTORE"
$CLICKHOUSE_CLIENT -m -q "
    CREATE TABLE t_05564_r ${TABLE} SETTINGS disk = $(s3_disk r);
    GRANT READ ON DISK TO ${USER_NAME};"
$CLICKHOUSE_CLIENT -q "BACKUP TABLE t_05564_r TO ${BACKUP} FORMAT Null"
RESTORE="RESTORE TABLE ${DB}.t_05564_r AS ${DB}.t_05564_r2 FROM ${BACKUP} FORMAT Null"
as_user "${RESTORE}" --restore_replace_external_engines_to_null=0
as_user "${RESTORE}" --restore_replace_external_engines_to_null=1
$CLICKHOUSE_CLIENT -q "EXISTS TABLE t_05564_r2"

echo "S: RESTORE ON CLUSTER"
as_user "RESTORE TABLE ${DB}.t_05564_r AS ${DB}.t_05564_s ON CLUSTER test_shard_localhost FROM ${BACKUP} FORMAT Null" \
    --distributed_ddl_output_mode=none
$CLICKHOUSE_CLIENT -q "EXISTS TABLE t_05564_s"

echo "N: a custom disk or its policy by name"
POLICY="'__05564_r_${DB}'"
BACKUP_N="Disk('backups', '05564_n_${CLICKHOUSE_TEST_UNIQUE_NAME}')"
DISTRIBUTED="ENGINE = Distributed(test_shard_localhost, ${DB}, t_05564_c, rand()"
NONE="--distributed_ddl_output_mode=none"
$CLICKHOUSE_CLIENT -m -q "
    GRANT TABLE ENGINE ON Log TO ${USER_NAME};
    GRANT TABLE ENGINE ON Distributed TO ${USER_NAME};
    GRANT ALTER SETTINGS ON ${REPLICATED_DB}.* TO ${USER_NAME};
    CREATE TABLE t_05564_n_src ${TABLE} SETTINGS storage_policy = ${POLICY};"
$CLICKHOUSE_CLIENT -q "CREATE TABLE ${REPLICATED_DB}.t_05564_n_alter ${TABLE}" > /dev/null
$CLICKHOUSE_CLIENT -q "BACKUP TABLE t_05564_n_src TO ${BACKUP_N} FORMAT Null"
as_user "CREATE TABLE t_05564_n ${TABLE} SETTINGS storage_policy = ${POLICY}"
as_user "CREATE TABLE ${REPLICATED_DB}.t_05564_n ${TABLE} SETTINGS storage_policy = ${POLICY}" ${NONE}
as_user "CREATE TABLE ${DB}.t_05564_n ON CLUSTER test_shard_localhost ${TABLE} SETTINGS storage_policy = ${POLICY}" ${NONE}
as_user "CREATE TABLE ${REPLICATED_DB}.t_05564_n_log (id UInt64) ENGINE = Log SETTINGS disk = '05564_r_${DB}'" ${NONE}
as_user "CREATE TABLE ${REPLICATED_DB}.t_05564_n_dist (id UInt64) ${DISTRIBUTED}, ${POLICY})" ${NONE}
as_user "CREATE TABLE ${DB}.t_05564_n_dist ON CLUSTER test_shard_localhost (id UInt64) ${DISTRIBUTED}, concat(${POLICY}, ''))" ${NONE}
as_user "ALTER TABLE ${REPLICATED_DB}.t_05564_n_alter MODIFY SETTING storage_policy = ${POLICY}" ${NONE}
as_user "ALTER TABLE ${DB}.t_05564_c ON CLUSTER test_shard_localhost MODIFY SETTING storage_policy = ${POLICY}" ${NONE}
as_user "RESTORE TABLE ${DB}.t_05564_n_src AS ${DB}.t_05564_n2 ON CLUSTER test_shard_localhost FROM ${BACKUP_N} FORMAT Null" ${NONE}
# A host can have a disk or a policy that this one does not. `local_remote` is a policy here, not a disk.
as_user "CREATE TABLE ${DB}.t_05564_n3 ON CLUSTER test_shard_localhost ${TABLE} SETTINGS storage_policy = '__05564_absent_${DB}'" ${NONE}
as_user "CREATE TABLE ${DB}.t_05564_n4 ON CLUSTER test_shard_localhost (id UInt64) ENGINE = Log SETTINGS disk = 'local_remote'" ${NONE}
$CLICKHOUSE_CLIENT -m -q "
    SELECT count() FROM system.tables WHERE database = currentDatabase() AND name IN ('t_05564_n', 't_05564_n_dist', 't_05564_n2');
    EXISTS TABLE ${REPLICATED_DB}.t_05564_n;
    EXISTS TABLE ${REPLICATED_DB}.t_05564_n_log;
    EXISTS TABLE ${REPLICATED_DB}.t_05564_n_dist;"

echo "G: with the S3 grant"
$CLICKHOUSE_CLIENT -q "GRANT READ, WRITE ON S3 TO ${USER_NAME}"
$CLICKHOUSE_CLIENT --user "${USER_NAME}" -m -q "
    CREATE TABLE t_05564_a ${TABLE} SETTINGS disk = $(s3_disk a);
    INSERT INTO t_05564_a SELECT number FROM numbers(10);
    SELECT count() FROM t_05564_a;"

echo "T: a short ATTACH uses the disk of its stored definition"
$CLICKHOUSE_CLIENT -q "REVOKE READ, WRITE ON S3 FROM ${USER_NAME}"
$CLICKHOUSE_CLIENT --user "${USER_NAME}" -q "DETACH TABLE t_05564_a"
as_user "ATTACH TABLE t_05564_a"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM t_05564_a"
