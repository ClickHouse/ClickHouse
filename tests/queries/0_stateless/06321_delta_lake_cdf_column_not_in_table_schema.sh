#!/usr/bin/env bash
# Tags: no-fasttest, no-msan
# Tag no-fasttest: delta-kernel pulls in extra dependencies.
# Tag no-msan: delta-kernel-rs (Rust) is not built under MSan, so DeltaLakeLocal is absent.

# The check for a column which the Delta table schema does not declare
# (https://github.com/ClickHouse/ClickHouse/issues/121641) and the change data feed.
# The columns of the feed (`_change_type`, `_commit_version`, `_commit_timestamp`) are added to the rows of
# every data file and are not in the table schema, so the check must not reject them while the feed is read.
# A column of the ClickHouse table which the table schema lacks is still reported, also next to them,
# and so is a column named like a column of the feed when the feed is not read.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DATA="${CUR_DIR}/data_delta_lake/kernel_data/cdf-table-with-dv"

# The Delta table schema is `value`.
CREATE="CREATE TABLE t (value Nullable(Int32), absent Nullable(String), _change_type String, _commit_version Int64)
ENGINE = DeltaLakeLocal('${DATA}')"

echo '--- the columns of the change data feed'
$CLICKHOUSE_LOCAL -q "
${CREATE};
SELECT _change_type, _commit_version, count(), min(value), max(value) FROM t
GROUP BY ALL ORDER BY ALL SETTINGS delta_lake_snapshot_start_version = 0;
"

echo '--- a column which the table schema lacks, with the change data feed'
ERROR=$($CLICKHOUSE_LOCAL -q "
${CREATE};
SELECT absent, _commit_version FROM t SETTINGS delta_lake_snapshot_start_version = 0;
" 2>&1)
echo "${ERROR}" | grep -m1 -oF "INCORRECT_DATA"
echo "${ERROR}" | grep -m1 -oF "Column absent is not present in the DeltaLake table schema"

echo '--- a column named like a column of the change data feed, without the change data feed'
ERROR=$($CLICKHOUSE_LOCAL -q "
${CREATE};
SELECT value, _commit_version FROM t;
" 2>&1)
echo "${ERROR}" | grep -m1 -oF "INCORRECT_DATA"
echo "${ERROR}" | grep -m1 -oF "Column _commit_version is not present in the DeltaLake table schema"

echo '--- the columns of the table schema, without the change data feed'
$CLICKHOUSE_LOCAL -q "
${CREATE};
SELECT count(), min(value), max(value) FROM t;
"
