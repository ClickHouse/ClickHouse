#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: PromQL needs ANTLR4, which is disabled in the fast-test build.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# PromQL works with `readonly = 1`: `prometheusQuery`, `prometheusQueryRange`, `timeSeriesSelector` and the `promql` dialect.
# They read the target tables with the `SELECT` grants of the user, so a user without them still can't read anything,
# but a user with them needs no `CREATE TEMPORARY TABLE`.

reader="reader_${CLICKHOUSE_DATABASE}"
writer="writer_${CLICKHOUSE_DATABASE}"

$CLICKHOUSE_CLIENT --allow_experimental_time_series_table 1 -m -q "
CREATE TABLE ts ENGINE = TimeSeries;
INSERT INTO ts (metric_name, tags, samples) VALUES ('up', map('job', 'a'), [(toDateTime64(100, 3), 1), (toDateTime64(110, 3), 2)]);
DROP USER IF EXISTS ${reader}, ${writer};
CREATE USER ${reader} NOT IDENTIFIED;
CREATE USER ${writer} NOT IDENTIFIED;
GRANT SELECT ON ${CLICKHOUSE_DATABASE}.* TO ${reader};
GRANT INSERT ON ${CLICKHOUSE_DATABASE}.ts TO ${writer};
"

readonly_client()
{
    $CLICKHOUSE_CLIENT --allow_experimental_time_series_table 1 --readonly 1 "$@"
}

for user in default "${reader}"; do
    echo "--- $([ "${user}" = default ] && echo default || echo reader)"
    readonly_client --user "${user}" -q "SELECT 'prometheusQuery', tags, value FROM prometheusQuery(${CLICKHOUSE_DATABASE}.ts, 'up', 110)"
    readonly_client --user "${user}" -q "
        SELECT 'prometheusQueryRange', tags, arrayMap(s -> (toUnixTimestamp(s.1), s.2), samples)
        FROM prometheusQueryRange(${CLICKHOUSE_DATABASE}.ts, 'up', 100, 110, 10)"
    readonly_client --user "${user}" -q "
        SELECT 'timeSeriesSelector', count() FROM timeSeriesSelector(database = '${CLICKHOUSE_DATABASE}', table = 'ts', selector = 'up', min_time = 0, max_time = 110, return_columns = 'timestamp_and_value')"
    echo "promql dialect"
    readonly_client --user "${user}" --dialect promql --promql_database "${CLICKHOUSE_DATABASE}" --promql_table ts \
        --promql_evaluation_time 110 -q "up" | cut -f1,3
done

echo "--- writer"
readonly_client --user "${writer}" -q "SELECT value FROM prometheusQuery(${CLICKHOUSE_DATABASE}.ts, 'up', 110)" 2>&1 \
    | grep -o -m1 'ACCESS_DENIED'

$CLICKHOUSE_CLIENT -q "DROP TABLE ts; DROP USER ${reader}, ${writer}"
