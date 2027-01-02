#!/usr/bin/env bash
# Tags: no-fasttest, atomic-database

# `read_overflow_mode = 'break'` is allowed in the query of an incremental refresh only for a `MergeTree` source,
# whose read stops at a part and reports the cursor where it stopped. A read of a `FileLog` source would report
# the cursor after the records that it did not read, so the definition is rejected.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

dir=${USER_FILES_PATH}/${CLICKHOUSE_TEST_UNIQUE_NAME}
rm -rf "$dir"
mkdir -p "$dir"
printf '1\n2\n' > "$dir/a.log"

${CLICKHOUSE_CLIENT} --query "
    CREATE TABLE src (k UInt64) ENGINE = FileLog('$dir', 'CSV');
    CREATE TABLE tgt (k UInt64) ENGINE = MergeTree ORDER BY k;
"
for mode in read_overflow_mode read_overflow_mode_leaf
do
    ${CLICKHOUSE_CLIENT} --query "
        CREATE MATERIALIZED VIEW mv REFRESH EVERY 10 YEAR APPEND INCREMENTAL TO tgt EMPTY
            AS SELECT k FROM src SETTINGS max_rows_to_read = 1, ${mode} = 'break'" 2>&1 | grep -o -F -m1 "\`${mode}\` = 'break' is not supported"
done
${CLICKHOUSE_CLIENT} --query "SELECT count() FROM system.tables WHERE database = currentDatabase() AND name = 'mv'"

${CLICKHOUSE_CLIENT} --query "DROP TABLE src; DROP TABLE tgt;"
rm -rf "$dir"
