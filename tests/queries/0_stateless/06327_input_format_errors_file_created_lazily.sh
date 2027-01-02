#!/usr/bin/env bash
# The file of `input_format_record_errors_file_path` is created on the first error, not for every parsed input.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

FILES_DIR="${CLICKHOUSE_USER_FILES_UNIQUE}"
mkdir -p "${FILES_DIR}"

${CLICKHOUSE_CLIENT} -q "CREATE TABLE t (a UInt8, b UInt8) ENGINE = MergeTree ORDER BY a"

# $1: the errors file name, $2: the CSV data, $3: input_format_parallel_parsing.
select_csv()
{
    ${CLICKHOUSE_CLIENT} -q "
        SELECT * FROM format(CSV, 'a UInt8, b UInt8', '$2') ORDER BY a
        SETTINGS input_format_allow_errors_num = 4, input_format_record_errors_file_path = '${FILES_DIR}/$1',
                 input_format_parallel_parsing = $3, max_parsing_threads = 2"
}

for async_insert in 0 1; do
    echo "--- INSERT without errors, async_insert = ${async_insert}"
    for i in 1 2 3; do
        ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&async_insert=${async_insert}&wait_for_async_insert=1&input_format_record_errors_file_path=${FILES_DIR}/insert.csv" \
            -d "INSERT INTO t VALUES (${i}, ${async_insert})"
    done
    ls "${FILES_DIR}"
done
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM t"

for parallel in 0 1; do
    echo "--- SELECT without errors, input_format_parallel_parsing = ${parallel}"
    select_csv clean.csv '1,1\n3,3' "${parallel}"
    ls "${FILES_DIR}"
done

for parallel in 0 1; do
    echo "--- SELECT with an error three times, input_format_parallel_parsing = ${parallel}"
    for i in 1 2 3; do
        select_csv "bad_${parallel}.csv" "1,1\n2,x${i}\n3,3" "${parallel}" > /dev/null
    done
    for file in "${FILES_DIR}/bad_${parallel}.csv"*; do
        echo "$(basename "${file}"): $(grep -o '2,x[0-9]' "${file}")"
    done
done

echo '--- SELECT from several files with errors at once'
for i in {1..8}; do
    yes bad | head -n 1000 > "${FILES_DIR}/many_${i}.csv"
done
for i in {1..10}; do
    ${CLICKHOUSE_CLIENT} -q "
        SELECT * FROM file('${FILES_DIR}/many_*.csv', CSV, 'a UInt32')
        SETTINGS input_format_allow_errors_num = 1000, input_format_record_errors_file_path = '${FILES_DIR}/errors_${i}.csv',
                 input_format_parallel_parsing = 0, max_threads = 8"
    ${CLICKHOUSE_CLIENT} -q "
        SELECT count() FROM file('${FILES_DIR}/errors_${i}.csv*', CSV,
            'time DateTime, database Nullable(String), table Nullable(String), offset UInt32, reason String, raw_data String')"
done

echo '--- The file cannot be created'
select_csv no_such_directory/clean.csv '1,1\n3,3' 0
select_csv no_such_directory/bad.csv '1,1\n2,x\n3,3' 0 2>&1 | grep -o -m1 'FILE_DOESNT_EXIST'

${CLICKHOUSE_CLIENT} -q "DROP TABLE t"
rm -rf "${FILES_DIR}"
