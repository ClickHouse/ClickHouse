#!/usr/bin/env bash
# A file renamed over another tracked file while the table is detached keeps its saved offset after the next `ATTACH`.

set -eu

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

logs_dir=${USER_FILES_PATH}/${CLICKHOUSE_TEST_UNIQUE_NAME}
mkdir -p "${logs_dir:?}"
rm -rf "${logs_dir:?}"/*
printf '1\n2\n' > "${logs_dir}/a.log"
printf '10\n20\n' > "${logs_dir}/b.log"

${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS filelog_rename_over SYNC"
${CLICKHOUSE_CLIENT} --query "CREATE TABLE filelog_rename_over (id UInt64) ENGINE = FileLog('${logs_dir}/', 'CSV') SETTINGS max_threads = 1"
${CLICKHOUSE_CLIENT} --query "SELECT _filename, id FROM filelog_rename_over ORDER BY _filename, id SETTINGS stream_like_engine_allow_direct_select = 1"
${CLICKHOUSE_CLIENT} --query "DETACH TABLE filelog_rename_over"

mv "${logs_dir}/a.log" "${logs_dir}/b.log"

${CLICKHOUSE_CLIENT} --query "ATTACH TABLE filelog_rename_over"
${CLICKHOUSE_CLIENT} --query "DETACH TABLE filelog_rename_over"
${CLICKHOUSE_CLIENT} --query "ATTACH TABLE filelog_rename_over"
${CLICKHOUSE_CLIENT} --query "SELECT 'after rename', count() FROM filelog_rename_over SETTINGS stream_like_engine_allow_direct_select = 1"

${CLICKHOUSE_CLIENT} --query "DROP TABLE filelog_rename_over SYNC"
rm -rf "${logs_dir:?}"
