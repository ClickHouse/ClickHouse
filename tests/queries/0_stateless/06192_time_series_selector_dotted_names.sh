#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: PromQL needs ANTLR4, which is disabled in the fast-test build.

# A dot in the name of a database or a table doesn't change the table `timeSeriesSelector` reads,
# and the table and the selector can be computed expressions.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The name of the database has a dot and is unique for the test run.
DOTTED_DATABASE="${CLICKHOUSE_DATABASE}.prod"

$CLICKHOUSE_CLIENT --allow_experimental_time_series_table 1 --session_timezone UTC --query "
    DROP DATABASE IF EXISTS \`${DOTTED_DATABASE}\`;
    CREATE DATABASE \`${DOTTED_DATABASE}\`;

    CREATE TABLE \`${DOTTED_DATABASE}\`.\`ts\` ENGINE = TimeSeries;
    INSERT INTO \`${DOTTED_DATABASE}\`.\`ts\` (metric_name, tags, samples) VALUES ('m', map(), [(toDateTime64(1, 3), 22.)]);

    CREATE TABLE \`${DOTTED_DATABASE}\`.\`metrics.ts\` ENGINE = TimeSeries;
    INSERT INTO \`${DOTTED_DATABASE}\`.\`metrics.ts\` (metric_name, tags, samples) VALUES ('m', map(), [(toDateTime64(1, 3), 33.)]);

    -- A dotted database name given separately is taken as the database as a whole.
    SELECT 'dotted_db', sum(arraySum(x -> x.2, samples)) FROM timeSeriesSelector('${DOTTED_DATABASE}', 'ts', 'm', min_time = 0, max_time = 10, return_columns = 'id_samples');
    SELECT 'dotted_db_by_name', sum(arraySum(x -> x.2, samples)) FROM timeSeriesSelector(database = '${DOTTED_DATABASE}', table = 'ts', selector = 'm', min_time = 0, max_time = 10, return_columns = 'id_samples');

    -- With the database given separately a dotted table name is kept whole instead of being split at the dot.
    SELECT 'dotted_table', sum(arraySum(x -> x.2, samples)) FROM timeSeriesSelector('${DOTTED_DATABASE}', 'metrics.ts', 'm', min_time = 0, max_time = 10, return_columns = 'id_samples');

    -- The table and the selector can be computed expressions, not only string literals.
    SELECT 'computed_selector', sum(arraySum(x -> x.2, samples)) FROM timeSeriesSelector('${DOTTED_DATABASE}', 'ts', concat('m', ''), min_time = 0, max_time = 10, return_columns = 'id_samples');
    SELECT 'computed_table', sum(arraySum(x -> x.2, samples)) FROM timeSeriesSelector('${DOTTED_DATABASE}', concat('t', 's'), 'm', min_time = 0, max_time = 10, return_columns = 'id_samples');

    -- The same holds for the calls of the table function generated for a PromQL query.
    SELECT 'promql_dotted_db', value FROM prometheusQuery('${DOTTED_DATABASE}', 'ts', 'm', time = 1);
    SELECT 'promql_dotted_table', value FROM prometheusQuery('${DOTTED_DATABASE}', 'metrics.ts', 'm', time = 1);

    DROP DATABASE \`${DOTTED_DATABASE}\`;
"
