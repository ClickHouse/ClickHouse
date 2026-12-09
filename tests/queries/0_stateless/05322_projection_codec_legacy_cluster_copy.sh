#!/usr/bin/env bash
# Tags: zookeeper, no-replicated-database, no-shared-merge-tree

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -euo pipefail

${CLICKHOUSE_CLIENT} -q "
DROP TABLE IF EXISTS ${CLICKHOUSE_DATABASE}.dst_denied ON CLUSTER test_shard_localhost FORMAT Null;
DROP TABLE IF EXISTS ${CLICKHOUSE_DATABASE}.dst_non_merge ON CLUSTER test_shard_localhost FORMAT Null;
DROP TABLE IF EXISTS ${CLICKHOUSE_DATABASE}.dst_current ON CLUSTER test_shard_localhost FORMAT Null;
DROP TABLE IF EXISTS ${CLICKHOUSE_DATABASE}.src;
CREATE TABLE ${CLICKHOUSE_DATABASE}.src
    (k UInt64, v UInt64, PROJECTION p (v CODEC(ZSTD)) AS (SELECT k, v ORDER BY k))
ENGINE = MergeTree ORDER BY k;
"

# A non-MergeTree destination does not copy projection metadata.
${CLICKHOUSE_CLIENT} --allow_projection_column_codecs_in_replicated_or_distributed_ddl 1 \
    --distributed_ddl_output_mode throw -q "
CREATE TABLE ${CLICKHOUSE_DATABASE}.dst_non_merge ON CLUSTER test_shard_localhost
AS ${CLICKHOUSE_DATABASE}.src ENGINE = Memory FORMAT Null;
"
${CLICKHOUSE_CLIENT} -q "
SELECT count() = 0 FROM system.projections
WHERE database = currentDatabase() AND table = 'dst_non_merge';
DROP TABLE dst_non_merge ON CLUSTER test_shard_localhost FORMAT Null;
"

# The initiator copies and normalizes the source before enqueueing, so the gate sees the inherited projection.
if denied_error=$(${CLICKHOUSE_CLIENT} --distributed_ddl_output_mode throw -q "
CREATE TABLE ${CLICKHOUSE_DATABASE}.dst_denied ON CLUSTER test_shard_localhost
AS ${CLICKHOUSE_DATABASE}.src FORMAT Null;
" 2>&1); then
    printf 'copy without the setting unexpectedly succeeded\n' >&2
    exit 1
fi
if [[ ${denied_error} != *SUPPORT_IS_DISABLED* ]]; then
    printf '%s\n' "${denied_error}" >&2
    exit 1
fi
printf 'SUPPORT_IS_DISABLED\n'
${CLICKHOUSE_CLIENT} --allow_projection_column_codecs_in_replicated_or_distributed_ddl 1 \
    --distributed_ddl_output_mode throw -q "
CREATE TABLE ${CLICKHOUSE_DATABASE}.dst_current ON CLUSTER test_shard_localhost
AS ${CLICKHOUSE_DATABASE}.src FORMAT Null;
"
${CLICKHOUSE_CLIENT} -q "
SELECT count() = 1 FROM system.projections
WHERE database = currentDatabase() AND table = 'dst_current' AND name = 'p';
INSERT INTO dst_current VALUES (1, 2);
SELECT sum(v) = 2 FROM dst_current;
DROP TABLE dst_current ON CLUSTER test_shard_localhost FORMAT Null;
DROP TABLE src;
"
