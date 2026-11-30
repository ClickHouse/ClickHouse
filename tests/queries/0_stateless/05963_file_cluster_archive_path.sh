#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the fast test build has no archive readers (ENABLE_LIBRARIES=0).

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

DIR="${CLICKHOUSE_TEST_UNIQUE_NAME}"
mkdir -p "${USER_FILES_PATH:?}/${DIR}"
cp "${CURDIR}"/data_minio/03036_archive{1,2}.{zip,tar} "${USER_FILES_PATH}/${DIR}/"

FILE="file("
FILE_CLUSTER="fileCluster('test_cluster_one_shard_three_replicas_localhost', "

# `fileCluster` reads the same rows as `file`, with either value of the archive distribution setting.
for path in \
    "03036_archive*.zip :: example*.csv" \
    "03036_archive*.tar :: example*.csv" \
    "03036_archive1.zip :: example1.csv" \
    "03036_archive*.zip :: example2.csv"
do
    echo "${path}"
    query="SELECT count(), sum(id), arraySort(groupUniqArray(replaceRegexpOne(_path, '^.*/', ''))) FROM {fn}'${DIR}/${path}', 'CSVWithNames', 'id UInt32, data String')"
    ${CLICKHOUSE_CLIENT} -q "${query//\{fn\}/${FILE}}"
    ${CLICKHOUSE_CLIENT} -q "${query//\{fn\}/${FILE_CLUSTER}} SETTINGS cluster_function_process_archive_on_multiple_nodes = 1"
    ${CLICKHOUSE_CLIENT} -q "${query//\{fn\}/${FILE_CLUSTER}} SETTINGS cluster_function_process_archive_on_multiple_nodes = 0"
done

echo "schema inference"
for fn in "${FILE}" "${FILE_CLUSTER}"; do
    ${CLICKHOUSE_CLIENT} -q "SELECT count(), sum(id) FROM ${fn}'${DIR}/03036_archive2.zip :: example*.csv')"
done

echo "missing archive excluded by a _file filter"
for fn in "${FILE}" "${FILE_CLUSTER}"; do
    ${CLICKHOUSE_CLIENT} -q "SELECT count() FROM ${fn}'${DIR}/missing.zip :: entry.csv', 'CSV', 'x UInt64') WHERE _file = 'other.csv'"
done

echo "allow_archive_path_syntax = 0"
# A plain file whose name has the archive form, next to the archive itself.
printf 'id,data\n100,a\n200,b\n' > "${USER_FILES_PATH}/${DIR}/03036_archive1.zip :: example1.csv"
for fn in "${FILE}" "${FILE_CLUSTER}"; do
    ${CLICKHOUSE_CLIENT} -q "SELECT count(), sum(id) FROM ${fn}'${DIR}/03036_archive1.zip :: example1.csv', 'CSVWithNames', 'id UInt32, data String') SETTINGS allow_archive_path_syntax = 0"
done

rm -rf "${USER_FILES_PATH:?}/${DIR:?}"
