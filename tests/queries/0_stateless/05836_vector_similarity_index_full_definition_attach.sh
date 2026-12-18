#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the vector similarity index needs `usearch`, which the fast test build does not include
# A full-definition ATTACH is rejected like CREATE when a vector similarity index is not allowed in a specialized MergeTree
# The ATTACH runs in clickhouse-local, which accepts the form.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_CLIENT -m -q "
DROP TABLE IF EXISTS tab;
CREATE TABLE tab (id UInt64, vec Array(Float32), INDEX idx vec TYPE vector_similarity('hnsw', 'L2Distance', 2)) ENGINE = ReplacingMergeTree ORDER BY id SETTINGS allow_vector_similarity_index_in_specialized_merge_tree = 0; -- { serverError SUPPORT_IS_DISABLED }
"

$CLICKHOUSE_LOCAL -m -q "
CREATE DATABASE d ENGINE = Atomic;
ATTACH TABLE d.tab UUID '7c3e9a52-4d1b-4f86-9a0e-5b2d8c61e3f7' (id UInt64, vec Array(Float32), INDEX idx vec TYPE vector_similarity('hnsw', 'L2Distance', 2)) ENGINE = ReplacingMergeTree ORDER BY id SETTINGS allow_vector_similarity_index_in_specialized_merge_tree = 0; -- { serverError SUPPORT_IS_DISABLED }
SELECT count() FROM system.tables WHERE database = 'd' AND name = 'tab';
"
