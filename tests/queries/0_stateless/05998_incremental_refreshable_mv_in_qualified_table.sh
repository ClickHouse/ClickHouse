#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# An incremental refreshable materialized view must read a single table. The analyzer reads the table `d.lookup` on
# the right side of `IN` also when the source has the column `d`, or when the database `d` has the name of the source.
# Here `d` is the current database: it is also the name of a column and of the source table.

DB="${CLICKHOUSE_DATABASE}"

${CLICKHOUSE_CLIENT} -q "
CREATE TABLE src (k UInt64, \`${DB}\` UInt64, t Tuple(x Array(UInt64))) ENGINE = MergeTree ORDER BY k
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
CREATE TABLE \`${DB}\` (k UInt64, allowed Array(UInt64)) ENGINE = MergeTree ORDER BY k
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
CREATE TABLE lookup (k UInt64) ENGINE = Memory;
CREATE TABLE tgt (k UInt64) ENGINE = MergeTree ORDER BY k;
"

function check()
{
    local name=$1
    local query=$2
    echo "${name}"
    ${CLICKHOUSE_CLIENT} -q "CREATE MATERIALIZED VIEW ${name} REFRESH EVERY 10 YEAR APPEND INCREMENTAL TO tgt EMPTY AS ${query}" 2>&1 \
        | grep -o -m1 'BAD_ARGUMENTS' || echo 'OK'
}

# The column `d` of the source has no subcolumn `lookup`: the table is read.
check mv_column_prefix "SELECT k FROM src WHERE k IN \`${DB}\`.lookup"
# The source has the name of the database, and has no column `lookup`: the table is read.
check mv_source_prefix "SELECT k FROM \`${DB}\` WHERE k IN \`${DB}\`.lookup"
check mv_alias_prefix "SELECT k FROM \`${DB}\` AS \`${DB}\` WHERE k IN \`${DB}\`.lookup"

# A subcolumn of the source and a column qualified with the name of the source are not tables.
check mv_subcolumn "SELECT k FROM src WHERE k IN t.x"
check mv_qualified_column "SELECT k FROM \`${DB}\` WHERE k IN \`${DB}\`.allowed"
