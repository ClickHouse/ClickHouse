#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: PromQL needs ANTLR4, which is disabled in the fast-test build.

# `timeSeriesSelector` with `filter_by_selector = false` returns the samples of all time series without reading their tags,
# so it requires the access to the samples table, and not to the tags table.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

USER_NAME="user_06524_${CLICKHOUSE_DATABASE}"

$CLICKHOUSE_CLIENT --allow_experimental_time_series_table=1 -q "
CREATE TABLE ts ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0;
INSERT INTO ts (metric_name, tags, samples) VALUES ('m', {'host': 'h1'}, [(100, 1)]), ('m', {'host': 'h2'}, [(100, 2)]);
DROP USER IF EXISTS $USER_NAME;
CREATE USER $USER_NAME;
GRANT CREATE TEMPORARY TABLE ON *.* TO $USER_NAME;
GRANT SELECT ON ${CLICKHOUSE_DATABASE}.ts TO $USER_NAME;
"

function inner_table()
{
    $CLICKHOUSE_CLIENT -q "SELECT name FROM system.tables WHERE database = currentDatabase() AND name LIKE '.inner_id.$1.%'"
}

function read_samples()
{
    echo "-- $1"
    for filter in true false; do
        $CLICKHOUSE_CLIENT --user "$USER_NAME" -q "
            SELECT count() FROM timeSeriesSelector('ts', 'm{host=\"h1\"}', return_columns = 'id_samples', filter_by_selector = $filter)" 2>&1 \
            | grep -o -m1 -E '^[0-9]+$|ACCESS_DENIED'
    done
}

read_samples "no access to the inner tables"
$CLICKHOUSE_CLIENT -q "GRANT SELECT ON ${CLICKHOUSE_DATABASE}.\`$(inner_table tags)\` TO $USER_NAME"
read_samples "access to the tags"
$CLICKHOUSE_CLIENT -q "GRANT SELECT ON ${CLICKHOUSE_DATABASE}.\`$(inner_table samples)\` TO $USER_NAME"
read_samples "access to the tags and the samples"
$CLICKHOUSE_CLIENT -q "REVOKE SELECT ON ${CLICKHOUSE_DATABASE}.\`$(inner_table tags)\` FROM $USER_NAME"
read_samples "access to the samples"

$CLICKHOUSE_CLIENT -q "DROP USER $USER_NAME; DROP TABLE ts"
