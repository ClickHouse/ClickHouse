#!/usr/bin/env bash

# A rotated file, which the glob of the path no longer matches, gets two hard links that the glob matches.
# It keeps its read position, both when the links are made while the table is detached and while it is attached.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

logs_dir=${USER_FILES_PATH}/${CLICKHOUSE_TEST_UNIQUE_NAME}

rm -rf "${logs_dir:?}"
mkdir -p "${logs_dir}"
printf '1\n2\n' > "${logs_dir}/a.log"
printf '10\n20\n' > "${logs_dir}/b.log"

${CLICKHOUSE_CLIENT} --query "CREATE TABLE file_log (id Int64) ENGINE = FileLog('${logs_dir}/*.log', 'CSV')"

# The directory watcher reports changes asynchronously, so read until the row $1 arrived.
function read_until()
{
    local rows=""
    for _ in {1..60}; do
        rows+=$(${CLICKHOUSE_CLIENT} --query "SELECT id FROM file_log SETTINGS stream_like_engine_allow_direct_select = 1")$'\n'
        grep -qx "$1" <<< "${rows}" && break
        sleep 0.5
    done
    echo "-- $2"
    grep . <<< "${rows}" | sort -n
}

read_until 20 "initial"

${CLICKHOUSE_CLIENT} --query "DETACH TABLE file_log"
mv "${logs_dir}/a.log" "${logs_dir}/a.log.1"
mv "${logs_dir}/b.log" "${logs_dir}/b.log.1"
printf '3\n' >> "${logs_dir}/a.log.1"
${CLICKHOUSE_CLIENT} --query "ATTACH TABLE file_log"
read_until 3 "rotated"

${CLICKHOUSE_CLIENT} --query "DETACH TABLE file_log"
ln "${logs_dir}/a.log.1" "${logs_dir}/a_link1.log"
ln "${logs_dir}/a.log.1" "${logs_dir}/a_link2.log"
${CLICKHOUSE_CLIENT} --query "ATTACH TABLE file_log"
printf '4\n' >> "${logs_dir}/a.log.1"
read_until 4 "linked while detached"

# Without a pause between the links, so that the macOS watcher sees them in one scan.
python3 -c '
import os, sys
os.link(sys.argv[1], sys.argv[2])
os.link(sys.argv[1], sys.argv[3])
' "${logs_dir}/b.log.1" "${logs_dir}/b_link1.log" "${logs_dir}/b_link2.log"
printf '30\n' >> "${logs_dir}/b.log.1"
read_until 30 "linked while attached"

${CLICKHOUSE_CLIENT} --query "DROP TABLE file_log"
rm -rf "${logs_dir:?}"
