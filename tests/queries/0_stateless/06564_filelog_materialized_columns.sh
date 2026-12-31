#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

logs_dir=${USER_FILES_PATH}/${CLICKHOUSE_TEST_UNIQUE_NAME}
mkdir -p "${logs_dir}"
rm -rf "${logs_dir:?}"/*

printf '{"k":1,"t":{"a":10}}\n{"k":2,"t":{"a":20}}\n' > "${logs_dir}/rows.jsonl"

engine="ENGINE = FileLog('${logs_dir}/rows.jsonl', 'JSONEachRow')"

# Every table reads the records once.
${CLICKHOUSE_CLIENT} --stream_like_engine_allow_direct_select=1 -q "
    CREATE TABLE like_virtual (k UInt64, _offset String MATERIALIZED toString(k + 100)) ${engine};
    SELECT k, _offset, _filename FROM like_virtual ORDER BY k;

    CREATE TABLE chained (k UInt64, t Tuple(a UInt64), c UInt8 MATERIALIZED 7, m UInt64 MATERIALIZED t.a + c) ${engine};
    SELECT k, m FROM chained ORDER BY k;

    CREATE TABLE only_count (k UInt64, m UInt8 MATERIALIZED 1) ${engine};
    SELECT count() FROM only_count;

    -- The records are read again after an expression throws.
    CREATE TABLE throwing (k UInt64, m UInt8 MATERIALIZED throwIf(k = 2)) ${engine};
    SELECT k, m FROM throwing ORDER BY k; -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
    SELECT k FROM throwing ORDER BY k;

    -- With max_block_size = 1 every record is a chunk of its own. The expressions are prepared once for all chunks.
    CREATE TABLE chunks (k UInt64, n UInt64 MATERIALIZED rowNumberInAllBlocks()) ${engine} SETTINGS max_block_size = 1;
    SELECT k, n FROM chunks ORDER BY k;

    -- Only the chunk that failed is read again.
    CREATE TABLE throwing_later (k UInt64, m UInt8 MATERIALIZED throwIf(k = 2)) ${engine} SETTINGS max_block_size = 1;
    SELECT k, m FROM throwing_later ORDER BY k; -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }
    SELECT k FROM throwing_later ORDER BY k;

    DROP TABLE like_virtual, chained, only_count, throwing, chunks, throwing_later;
"

rm -rf "${logs_dir:?}"
