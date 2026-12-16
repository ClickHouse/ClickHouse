#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: Fast tests don't build external libraries (SQLite)

# A corrupt SQLite database file is an error of the `SQLite` format, both when it is read from a file and when it is
# read from memory (standard input).

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

BASE="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
STDERR_FILE="${BASE}.stderr"

function cleanup()
{
    rm -f "${BASE}.sqlite" "${BASE}_truncated.sqlite" "${BASE}_page_type.sqlite" "${BASE}_cell_pointer.sqlite" "${STDERR_FILE}"
}
trap cleanup EXIT
cleanup

# 300 rows take the root page 2 (an interior page) and leaf pages from page 3, with the default page size of 4096 bytes.
sqlite3 "${BASE}.sqlite" "
PRAGMA page_size = 4096;
CREATE TABLE t (x INTEGER, s TEXT);
WITH RECURSIVE r(n) AS (VALUES (1) UNION ALL SELECT n + 1 FROM r WHERE n < 300) INSERT INTO t SELECT n, printf('%.50c', 'a') FROM r;
"

# The page count in the header is larger than the file.
head -c 6000 "${BASE}.sqlite" > "${BASE}_truncated.sqlite"
# An invalid page type of the root page of the table.
cp "${BASE}.sqlite" "${BASE}_page_type.sqlite"
printf '\377' | dd of="${BASE}_page_type.sqlite" bs=1 seek=4096 conv=notrunc 2> /dev/null
# The first cell pointer of the first leaf page points past the end of the page.
cp "${BASE}.sqlite" "${BASE}_cell_pointer.sqlite"
printf '\377\377' | dd of="${BASE}_cell_pointer.sqlite" bs=1 seek=8200 conv=notrunc 2> /dev/null

STRUCTURE='x Nullable(Int64), s Nullable(String)'

# Prints the result, or the error code with the reason reported by SQLite.
function run()
{
    local output
    output=$("$@" 2> "${STDERR_FILE}")
    local status=$?
    if grep -q -F 'DB::Exception' "${STDERR_FILE}"; then
        local code reason
        code=$(grep -o -E '\((SQLITE_ENGINE_ERROR|CANNOT_PARSE_INPUT_ASSERTION_FAILED|INCORRECT_DATA)\)' "${STDERR_FILE}" | head -n1 | tr -d '()')
        reason=$(grep -o -E 'database disk image is malformed|file is not a database' "${STDERR_FILE}" | head -n1)
        echo "${code}: ${reason}"
    elif [[ ${status} -ne 0 ]]; then
        echo "exit status ${status}"
        cat "${STDERR_FILE}"
    else
        echo "${output}"
    fi
}

for suffix in '' '_truncated' '_page_type' '_cell_pointer'; do
    echo "-- ${suffix:-valid}"
    run ${CLICKHOUSE_LOCAL} --query "SELECT count(), sum(x) FROM file('${BASE}${suffix}.sqlite', SQLite, '${STRUCTURE}')"
    run ${CLICKHOUSE_LOCAL} --input-format SQLite --structure "${STRUCTURE}" --query "SELECT count(), sum(x) FROM table" < "${BASE}${suffix}.sqlite"
done
