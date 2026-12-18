#!/usr/bin/env bash
# Fail point state is process global and each clickhouse-local invocation owns its own, so arming
# one here cannot reach a concurrent test: no no-parallel tag is needed.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

LOCAL_DIR=$(mktemp -d "${CLICKHOUSE_TMP}/06137_parquet_task_error_XXXXXX")
trap 'rm -rf "${LOCAL_DIR}"' EXIT

LOCAL=(${CLICKHOUSE_LOCAL} --path "${LOCAL_DIR}")

# One row group, so the fail point fires in the tail of the only row group's last task.
"${LOCAL[@]}" --query "
    INSERT INTO FUNCTION file('${LOCAL_DIR}/data.parquet', Parquet)
    SELECT number AS x FROM numbers(10)
    SETTINGS engine_file_truncate_on_insert = 1, output_format_parquet_row_group_size = 1000000,
        output_format_parquet_row_group_size_bytes = 1000000000;
"

# A thread pool, not the inline mode of max_parsing_threads = 1, where the task runs inside read().
settings=(--max_parsing_threads 4 --use_columns_cache 0)
query="SELECT sum(x) FROM file('${LOCAL_DIR}/data.parquet', Parquet)"

"${LOCAL[@]}" "${settings[@]}" --query "${query}"

# A decoding task fails after read() saw every row group done: its error is reported.
"${LOCAL[@]}" "${settings[@]}" --query "
    SYSTEM ENABLE FAILPOINT parquet_read_manager_throw_after_row_group_read;
    ${query}
" 2>&1 | grep -o -m1 'FAULT_INJECTED'
