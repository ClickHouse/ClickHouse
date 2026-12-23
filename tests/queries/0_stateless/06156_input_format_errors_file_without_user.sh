#!/usr/bin/env bash

# `input_format_record_errors_file_path` writes the rows that could not be parsed into a file under `user_files`.
# Where the data is read without a user (a streaming engine consuming in the background, the source of a
# dictionary, a query replayed by ON CLUSTER), the context has full access, so nothing can authorize the file
# and it is refused.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DATA_DIR="${USER_FILES_PATH}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
# The setting takes a path relative to `user_files`.
ERRORS_DIR="${CLICKHOUSE_TEST_UNIQUE_NAME}"
REFUSAL="can be done only on behalf of a user"
# A user is a global object, so its name carries the name of the database of this run.
user="user_${CLICKHOUSE_TEST_UNIQUE_NAME}"
db="${CLICKHOUSE_DATABASE}_atomic"

cleanup()
{
    ${CLICKHOUSE_CLIENT} -m -q "
        DROP TABLE IF EXISTS mv SYNC;
        DROP TABLE IF EXISTS file_log SYNC;
        DROP TABLE IF EXISTS dst SYNC;
        DROP DICTIONARY IF EXISTS dict_no_errors_file;
        DROP DICTIONARY IF EXISTS dict_errors_file;
        DROP DATABASE IF EXISTS $db SYNC;
        DROP USER IF EXISTS $user;"
    rm -rf "${DATA_DIR:?}"
}
trap cleanup EXIT
cleanup

mkdir -p "${DATA_DIR}/file_log"
printf '1,1\n2,x\n3,3\n' > "${DATA_DIR}/src.csv"
cp "${DATA_DIR}/src.csv" "${DATA_DIR}/file_log/src.csv"

# Prints how many errors files exist for the name: the logger appends a numeric suffix to a name that is taken.
function errors_files()
{
    find "${DATA_DIR}" -maxdepth 1 -name "$1*" | wc -l
}

echo "--- A query of a user records the errors"
${CLICKHOUSE_CLIENT} -q "
    SELECT * FROM file('${DATA_DIR}/src.csv', CSV, 'a UInt8, b UInt8') ORDER BY a
    SETTINGS input_format_allow_errors_num = 4, input_format_record_errors_file_path = '${ERRORS_DIR}/query.csv'"
errors_files query.csv
${CLICKHOUSE_CLIENT} -q "
    SELECT offset, raw_data FROM file('${DATA_DIR}/query.csv', CSV,
        'time DateTime, database Nullable(String), table Nullable(String), offset UInt32, reason String, raw_data String')"

echo "--- The source of a dictionary does not, even for a user who may not write files"
${CLICKHOUSE_CLIENT} -m -q "
    CREATE USER $user;
    GRANT CREATE DICTIONARY, dictGet ON ${CLICKHOUSE_DATABASE}.* TO $user;
    GRANT READ ON FILE TO $user;"

for name in no_errors_file errors_file; do
    settings="input_format_allow_errors_num = 4"
    [ "$name" = errors_file ] && settings="$settings, input_format_record_errors_file_path = '${ERRORS_DIR}/dict.csv'"
    ${CLICKHOUSE_CLIENT} --user "$user" -q "
        CREATE DICTIONARY dict_${name} (a UInt64, b UInt64)
        PRIMARY KEY a
        SOURCE(FILE(path '${DATA_DIR}/src.csv' format 'CSV'))
        LAYOUT(FLAT())
        LIFETIME(0)
        SETTINGS(${settings})"
    # Prints either the refusal, or the value if the dictionary was loaded.
    ${CLICKHOUSE_CLIENT} --user "$user" -q "SELECT dictGet('dict_${name}', 'b', 3::UInt64)" 2>&1 \
        | grep -o -m1 -e "${REFUSAL}" -e '^3$'
done
errors_files dict.csv

echo "--- Nor does a streaming engine consuming in the background"
${CLICKHOUSE_CLIENT} -m -q "
    CREATE TABLE dst (a UInt8, b UInt8) ENGINE = MergeTree ORDER BY a;

    CREATE TABLE file_log (a UInt8, b UInt8)
    ENGINE = FileLog('${DATA_DIR}/file_log/', 'CSV')
    SETTINGS poll_directory_watch_events_backoff_max = 1000, input_format_allow_errors_num = 4,
        input_format_record_errors_file_path = '${ERRORS_DIR}/file_log.csv';

    CREATE MATERIALIZED VIEW mv TO dst AS SELECT a, b FROM file_log;"

# The consumer logs the refusal with the path of this run as an error (the text of this query is logged too,
# but with a lower level). Without the refusal both good rows arrive.
REFUSALS_LOGGED="
    SELECT count() > 0 FROM system.text_log
    WHERE event_time >= now() - INTERVAL 10 MINUTE AND level = 'Error'
        AND message LIKE '%${REFUSAL}%' AND message LIKE '%${ERRORS_DIR}/file_log.csv%'"
for _ in $(seq 1 600); do
    [ "$(${CLICKHOUSE_CLIENT} -q "SELECT count() FROM dst")" -ge 2 ] && break
    [ "$(${CLICKHOUSE_CLIENT} -m -q "SYSTEM FLUSH LOGS text_log; ${REFUSALS_LOGGED}")" = 1 ] && break
    sleep 0.5
done
${CLICKHOUSE_CLIENT} -m -q "SYSTEM FLUSH LOGS text_log; SELECT (SELECT count() FROM dst), (${REFUSALS_LOGGED})"
errors_files file_log.csv

echo "--- Nor does a query replayed by ON CLUSTER"
${CLICKHOUSE_CLIENT} -q "CREATE DATABASE $db ENGINE = Atomic"
${CLICKHOUSE_CLIENT} -q "
    CREATE TABLE $db.t ON CLUSTER test_shard_localhost ENGINE = Memory
    AS SELECT * FROM file('${DATA_DIR}/src.csv', CSV, 'a UInt8, b UInt8')
    SETTINGS input_format_allow_errors_num = 4, input_format_record_errors_file_path = '${ERRORS_DIR}/on_cluster.csv'
    FORMAT Null" 2>&1 | grep -o -m1 -e "${REFUSAL}"
errors_files on_cluster.csv
