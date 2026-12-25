#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the fast test build has no archive readers (ENABLE_LIBRARIES=0).

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

DIR="${CLICKHOUSE_TEST_UNIQUE_NAME}"
mkdir -p "${USER_FILES_PATH:?}/${DIR}"
for archive in 1.zip 2.zip 1.tar 2.tar; do
    cp "${CURDIR}/data_minio/03036_archive${archive}" "${USER_FILES_PATH}/${DIR}/05963_archive${archive}"
done

FILE="file("
FILE_CLUSTER="fileCluster('test_cluster_one_shard_three_replicas_localhost', "

# `fileCluster` reads the same rows as `file`, with either value of the archive distribution setting.
for path in \
    "05963_archive*.zip :: example*.csv" \
    "05963_archive*.tar :: example*.csv" \
    "05963_archive1.zip :: example1.csv" \
    "05963_archive*.zip :: example2.csv"
do
    echo "${path}"
    query="SELECT count(), sum(id), arraySort(groupUniqArray(replaceRegexpOne(_path, '^.*/', ''))) FROM {fn}'${DIR}/${path}', 'CSVWithNames', 'id UInt32, data String')"
    ${CLICKHOUSE_CLIENT} -q "${query//\{fn\}/${FILE}}"
    ${CLICKHOUSE_CLIENT} -q "${query//\{fn\}/${FILE_CLUSTER}} SETTINGS cluster_function_process_archive_on_multiple_nodes = 1"
    ${CLICKHOUSE_CLIENT} -q "${query//\{fn\}/${FILE_CLUSTER}} SETTINGS cluster_function_process_archive_on_multiple_nodes = 0"
done

echo "schema inference"
for fn in "${FILE}" "${FILE_CLUSTER}"; do
    ${CLICKHOUSE_CLIENT} -q "SELECT count(), sum(id) FROM ${fn}'${DIR}/05963_archive2.zip :: example*.csv')"
done

echo "missing archive excluded by a _file filter"
for fn in "${FILE}" "${FILE_CLUSTER}"; do
    ${CLICKHOUSE_CLIENT} -q "SELECT count() FROM ${fn}'${DIR}/missing.zip :: entry.csv', 'CSV', 'x UInt64') WHERE _file = 'other.csv'"
done

echo "workers whose user disables the archive syntax"
# With the cluster secret the workers run the query as this user; the initiator's session resets the setting.
USER_NAME="u_05963_${CLICKHOUSE_DATABASE}"
${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS ${USER_NAME}"
${CLICKHOUSE_CLIENT} -q "CREATE USER ${USER_NAME} IDENTIFIED WITH no_password SETTINGS allow_archive_path_syntax = 0"
${CLICKHOUSE_CLIENT} -q "GRANT READ ON FILE TO ${USER_NAME}"
${CLICKHOUSE_CLIENT} -q "GRANT CREATE TEMPORARY TABLE, REMOTE ON *.* TO ${USER_NAME}"
${CLICKHOUSE_CLIENT} -m -q "
    CREATE TABLE dst (id UInt32) ENGINE = MergeTree ORDER BY id;
    CREATE TABLE dst_distributed AS dst ENGINE = Distributed(test_cluster_interserver_secret, currentDatabase(), dst);
    CREATE TABLE dst_replicated (id UInt32) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/05963_dst_replicated', 'r1') ORDER BY id;"
${CLICKHOUSE_CLIENT} -q "GRANT SELECT, INSERT ON ${CLICKHOUSE_DATABASE}.* TO ${USER_NAME}"
SOURCE="fileCluster('test_cluster_interserver_secret', '${DIR}/05963_archive*.zip :: example2.csv', 'CSVWithNames', 'id UInt32, data String')"
for path in "05963_archive1.zip :: example1.csv" "05963_archive*.zip :: example2.csv"; do
    ${CLICKHOUSE_CLIENT} --user "${USER_NAME}" -m -q "SET allow_archive_path_syntax = DEFAULT; SELECT count(), sum(id) FROM fileCluster('test_cluster_interserver_secret', '${DIR}/${path}', 'CSVWithNames', 'id UInt32, data String')"
done
for table in dst_distributed dst_replicated; do
    ${CLICKHOUSE_CLIENT} --user "${USER_NAME}" -m -q "SET allow_archive_path_syntax = DEFAULT; INSERT INTO ${table} SELECT id FROM ${SOURCE} SETTINGS parallel_distributed_insert_select = 2"
done
${CLICKHOUSE_CLIENT} -q "SELECT count(), sum(id) FROM dst"
${CLICKHOUSE_CLIENT} -q "SELECT count(), sum(id) FROM dst_replicated"
${CLICKHOUSE_CLIENT} -q "DROP USER ${USER_NAME}"

echo "allow_archive_path_syntax = 0"
# A plain file whose name has the archive form, next to the archive itself.
printf 'id,data\n100,a\n200,b\n' > "${USER_FILES_PATH}/${DIR}/05963_archive1.zip :: example1.csv"
for fn in "${FILE}" "${FILE_CLUSTER}"; do
    ${CLICKHOUSE_CLIENT} -q "SELECT count(), sum(id) FROM ${fn}'${DIR}/05963_archive1.zip :: example1.csv', 'CSVWithNames', 'id UInt32, data String') SETTINGS allow_archive_path_syntax = 0"
done

rm -rf "${USER_FILES_PATH:?}/${DIR:?}"
