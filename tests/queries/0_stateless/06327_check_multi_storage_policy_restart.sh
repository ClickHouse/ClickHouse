#!/usr/bin/env bash
# A table whose stored definition sets `storage_policy` more than once (as servers that did not
# reject such a `CREATE` could persist) must load on restart: only the last value is effective, and
# an earlier one naming a nonexistent policy must not be resolved by the metadata scan.
# https://github.com/ClickHouse/ClickHouse/issues/101374

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

work_dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_policy"
rm -rf "${work_dir}"
mkdir -p "${work_dir}"

# A private instance, so that its metadata can be edited and it can be "restarted".
local_opts=(--path "${work_dir}/db")

${CLICKHOUSE_LOCAL} "${local_opts[@]}" --query "
CREATE TABLE t (id UInt64) ENGINE = MergeTree ORDER BY id SETTINGS storage_policy = 'default';
INSERT INTO t SELECT number FROM numbers(10);
"

# Rewrite the stored definition the way an older server persisted it.
metadata_file=$(readlink -f "${work_dir}/db/metadata/default/t.sql")
sed -i "s/storage_policy = 'default'/storage_policy = 'nonexistent_policy', storage_policy = 'default'/" "${metadata_file}"
grep -c "storage_policy = 'nonexistent_policy', storage_policy = 'default'" "${metadata_file}"

# The table loads on restart and uses the effective policy.
${CLICKHOUSE_LOCAL} "${local_opts[@]}" --query "SELECT count(), storage_policy FROM t, system.tables WHERE database = currentDatabase() AND name = 't' GROUP BY storage_policy"

rm -rf "${work_dir}"
