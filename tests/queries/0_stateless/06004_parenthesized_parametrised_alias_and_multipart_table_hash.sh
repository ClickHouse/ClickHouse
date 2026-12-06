#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A parenthesized expression with a parametrised alias must round-trip through formatting: the
# Debug build compares the tree hashes of the original and the reparsed query before execution.
${CLICKHOUSE_CLIENT} --param_p=resolved --query "SELECT (1) AS {p:Identifier}"
${CLICKHOUSE_CLIENT} --param_p=resolved --query "SELECT (1 + 2) AS {p:Identifier}"
${CLICKHOUSE_CLIENT} --param_p=resolved --query "SELECT ((1 + 2) AS {p:Identifier}) + 1"
${CLICKHOUSE_CLIENT} --query "SELECT formatQuerySingleLine('SELECT (1 + 2) AS {p:Identifier}')"

# A multipart table identifier is formatted as a database and a single quoted table name, so
# `db.ns.t` and ``db.`ns.t` `` must have the same tree hash, and share one query cache entry.
${CLICKHOUSE_CLIENT} --multiquery --query "
SET enable_table_namespaces = 1;
CREATE TABLE \`ns.t\` (x UInt64) ENGINE = Memory;
INSERT INTO \`ns.t\` VALUES (1);
SET use_query_cache = 1, query_cache_min_query_duration = 0, query_cache_min_query_runs = 0,
    query_cache_tag = '${CLICKHOUSE_DATABASE}_06004';
SELECT x FROM ${CLICKHOUSE_DATABASE}.ns.t;
SELECT x FROM ${CLICKHOUSE_DATABASE}.\`ns.t\`;
SELECT count() FROM system.query_cache WHERE tag = '${CLICKHOUSE_DATABASE}_06004' SETTINGS use_query_cache = 0;
DROP TABLE \`ns.t\`;
"
