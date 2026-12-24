#!/usr/bin/env bash
# `input_format_record_errors_file_path` makes the server write a file into `user_files`, a write to the
# `FILE` source, so it needs the `WRITE ON FILE` grant and is refused in readonly mode, which every
# HTTP GET request implies.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

FILES_DIR="${CLICKHOUSE_USER_FILES_UNIQUE}"
mkdir -p "${FILES_DIR}"
USER_NOFILE="u_nofile_${CLICKHOUSE_TEST_UNIQUE_NAME}"
USER_WRITE="u_write_${CLICKHOUSE_TEST_UNIQUE_NAME}"
USER_URL="u_url_${CLICKHOUSE_TEST_UNIQUE_NAME}"

${CLICKHOUSE_CLIENT} -q "
DROP USER IF EXISTS ${USER_NOFILE}, ${USER_WRITE}, ${USER_URL};
CREATE USER ${USER_NOFILE} IDENTIFIED WITH no_password;
CREATE USER ${USER_WRITE} IDENTIFIED WITH no_password;
CREATE USER ${USER_URL} IDENTIFIED WITH no_password;
GRANT CREATE TEMPORARY TABLE ON *.* TO ${USER_NOFILE}, ${USER_WRITE};
GRANT WRITE ON FILE TO ${USER_WRITE};
GRANT CREATE TEMPORARY TABLE ON *.* TO ${USER_URL};
GRANT READ ON URL TO ${USER_URL};
"

# Prints what one query left on disk. The no-side-effect half of every denial is asserted with it:
# a refusal that still created the file would regress silently.
state() {
    if ! compgen -G "${FILES_DIR}/$1.csv*" > /dev/null; then
        echo "absent"
    elif [ -f "${FILES_DIR}/$1.csv" ] && grep -q '2,x' "${FILES_DIR}/$1.csv"; then
        echo "recorded"
    else
        echo "unexpected"
    fi
}

# $1: the errors file name (empty: do not record errors), $2: input_format_parallel_parsing.
recording_select() {
    local record=""
    [ -n "$1" ] && record=", input_format_record_errors_file_path = '${FILES_DIR}/$1.csv'"
    echo "SELECT * FROM format(CSV, 'a UInt8, b UInt8', '1,1\n2,x\n3,3') ORDER BY a
          SETTINGS input_format_allow_errors_num = 4${record},
                   input_format_parallel_parsing = $2, max_parsing_threads = 2"
}

# The source is this server's own HTTP endpoint: SELECT '1,1\n2,x\n3,3' FORMAT RawBLOB.
CSV_URL="http://127.0.0.1:${CLICKHOUSE_PORT_HTTP}/?query=SELECT%20%271%2C1%5Cn2%2Cx%5Cn3%2C3%27%20FORMAT%20RawBLOB"

# $1: the errors file name (empty: do not record errors).
cluster_select() {
    local record=""
    [ -n "$1" ] && record=", input_format_record_errors_file_path = '${FILES_DIR}/$1.csv'"
    echo "SELECT * FROM urlCluster('test_shard_localhost', '${CSV_URL}', CSV, 'a UInt8, b UInt8') ORDER BY a
          SETTINGS input_format_allow_errors_num = 4${record},
                   input_format_parallel_parsing = 0"
}

echo '--- fixture control: a direct write into the FILE source is refused'
${CLICKHOUSE_CLIENT} --user "${USER_NOFILE}" -q \
    "INSERT INTO FUNCTION file('${FILES_DIR}/direct.csv', CSV, 'x UInt8') VALUES (1)" 2>&1 | grep -o -m1 '(ACCESS_DENIED)'

echo '--- control: the same query without recording errors is allowed'
${CLICKHOUSE_CLIENT} --user "${USER_NOFILE}" -q "$(recording_select '' 0)"

echo '--- no FILE grant, input_format_parallel_parsing = 0'
${CLICKHOUSE_CLIENT} --user "${USER_NOFILE}" -q "$(recording_select nofile_serial 0)" 2>&1 | grep -o -m1 '(ACCESS_DENIED)'
state nofile_serial

echo '--- no FILE grant, input_format_parallel_parsing = 1'
${CLICKHOUSE_CLIENT} --user "${USER_NOFILE}" -q "$(recording_select nofile_parallel 1)" 2>&1 | grep -o -m1 '(ACCESS_DENIED)'
state nofile_parallel

echo '--- no FILE grant, no bad row'
${CLICKHOUSE_CLIENT} --user "${USER_NOFILE}" -q "
    SELECT * FROM format(CSV, 'a UInt8, b UInt8', '1,1\n3,3') ORDER BY a
    SETTINGS input_format_allow_errors_num = 4, input_format_record_errors_file_path = '${FILES_DIR}/nofile_clean.csv',
             input_format_parallel_parsing = 0" 2>&1 | grep -o -m1 '(ACCESS_DENIED)'
state nofile_clean

echo '--- WRITE ON FILE, input_format_parallel_parsing = 0'
${CLICKHOUSE_CLIENT} --user "${USER_WRITE}" -q "$(recording_select write_serial 0)"
state write_serial

echo '--- WRITE ON FILE, input_format_parallel_parsing = 1'
${CLICKHOUSE_CLIENT} --user "${USER_WRITE}" -q "$(recording_select write_parallel 1)"
state write_parallel

echo '--- WRITE ON FILE, readonly = 2'
${CLICKHOUSE_CLIENT} --user "${USER_WRITE}" --readonly 2 -q "$(recording_select readonly_2 0)" 2>&1 | grep -o -m1 '(READONLY)'
state readonly_2

echo '--- WRITE ON FILE, HTTP GET'
${CLICKHOUSE_CURL} -sS --get "${CLICKHOUSE_URL}&user=${USER_WRITE}" --data-urlencode "query=$(recording_select http_get 0)" |
    grep -o -m1 'method GET implies readonly'
state http_get

echo '--- READ ON URL, urlCluster without recording errors'
${CLICKHOUSE_CLIENT} --user "${USER_URL}" -q "$(cluster_select '')"

echo '--- READ ON URL, urlCluster'
${CLICKHOUSE_CLIENT} --user "${USER_URL}" -q "$(cluster_select url_cluster)" 2>&1 | grep -o -m1 '(ACCESS_DENIED)'
state url_cluster

${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS ${USER_NOFILE}, ${USER_WRITE}, ${USER_URL}"
rm -rf "${FILES_DIR}"
