#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# Tag no-fasttest: PromQL needs ANTLR4, which is disabled in the fast-test build.
# Tag no-replicated-database: this test replays stored definitions with `DETACH TABLE` + `ATTACH TABLE`,
#                             and `DatabaseReplicated::checkQueryValid` rejects a non-permanent `DETACH TABLE`.
#
# `CREATE TABLE ... AS timeSeriesSelector(...)` / `AS prometheusQuery(...)` / `AS timeSeriesFindMetricFamilies(...)`
# stores the table-function call as the table's definition. Replaying that definition must not require the
# objects it names to exist - otherwise a dropped source table makes the definition unloadable, and with
# async_load_databases = 0 one failed load job takes the whole server down. Only reading such a table may fail.
# A fresh call (SELECT, DESCRIBE, CREATE, a full ATTACH) still validates its source and checks SHOW COLUMNS on it.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

CLIENT="$CLICKHOUSE_CLIENT --allow_experimental_time_series_table=1"
OTHER_DB="${CLICKHOUSE_DATABASE}_source"
LOADER_DB="${CLICKHOUSE_DATABASE}_loader"
USER_DB="${CLICKHOUSE_DATABASE}_user"
TEST_USER="u_${CLICKHOUSE_DATABASE}"
USER_CLIENT="$CLIENT --user $TEST_USER"
ARGS="min_time = 0, max_time = 9999999999, return_columns = 'id_timestamp_value'"
SEL_COLUMNS="\`id\` Tuple(UInt64, LowCardinality(UUID)), \`timestamp\` DateTime64(3), \`value\` Float64"
# Every insert below is INSERT ... SELECT: the client keeps reading stdin for further rows of an inline
# VALUES payload, and stdin here is an inherited pipe that never ends, so the test would hang.

# Prints the error name of a failing query, or 'no error' when it unexpectedly succeeds.
error_of() {
    local err name
    err=$("$@" 2>&1 >/dev/null) && { echo 'no error'; return; }
    name=$(grep -oE '\([A-Z_]+\)$' <<<"$err" | head -1 | tr -d '()')
    echo "${name:-unexpected error: $(head -c 120 <<<"$err")}"
}

# Replays the stored definition of a table the way a server restart does.
reattach() { $CLIENT -q "DETACH TABLE $1" && $CLIENT -q "ATTACH TABLE $1" && echo "attached $1"; }

# The column list of a table function call, for a CREATE TABLE with explicit columns.
columns_of() { $CLIENT --print_pretty_type_names=0 -q "DESCRIBE $1" --format TSVRaw | awk -F'\t' '{ printf "%s`%s` %s", (NR > 1 ? ", " : ""), $1, $2 }'; }

echo '--- (a) control: with its source intact a replayed definition still reads its row ---'
$CLIENT -mn -q "
    CREATE TABLE ts ENGINE = TimeSeries;
    INSERT INTO ts (metric_name, tags, samples) SELECT 'up', map('job', 'prometheus'), [(1000, 42)];
    CREATE TABLE sel AS timeSeriesSelector(ts, 'up', $ARGS);
    CREATE TABLE pq  AS prometheusQuery(ts, 'up', time = 1000);
    CREATE TABLE pqr AS prometheusQueryRange(ts, 'up', start_time = 1000, end_time = 1300, step = 60);
    INSERT INTO ts (metric_family, type) SELECT 'up', 'gauge';
    CREATE TABLE fam AS timeSeriesFindMetricFamilies(ts, metric_family = 'up');
"
reattach sel
reattach pq
reattach pqr
reattach fam
$CLIENT -q "SELECT count() FROM sel"
$CLIENT -q "SELECT count() FROM pq"
# One row per series, so count() cannot see the step. The number of evaluation timestamps can: over
# 1000..1300 this is 5 at step 60, 10 at step 30 and 3 at step 120.
$CLIENT -q "SELECT sum(length(samples)) FROM pqr"
$CLIENT -q "SELECT metric_family, type FROM fam"

echo '--- (b) after the source is dropped all four definitions still attach ---'
$CLIENT -q "DROP TABLE ts SYNC"
reattach sel
reattach pq
reattach pqr
reattach fam

echo '--- (c) and reading them reports the missing source ---'
error_of $CLIENT -q "SELECT count() FROM sel"
error_of $CLIENT -q "SELECT count() FROM pq"
error_of $CLIENT -q "SELECT sum(length(samples)) FROM pqr"
error_of $CLIENT -q "SELECT count() FROM fam"

echo '--- (d) a full-definition ATTACH still validates the source, like CREATE ---'
uuid=$($CLIENT -q "SELECT generateUUIDv4()")
error_of $CLIENT --send_logs_level=fatal -q "
    ATTACH TABLE never_existed UUID '$uuid' ($SEL_COLUMNS) AS timeSeriesSelector(no_such_time_series_table, 'up', $ARGS)"

echo '--- (e) after the source is renamed the definition still attaches, and the read reports it ---'
$CLIENT -mn -q "
    CREATE TABLE ts_renamed ENGINE = TimeSeries;
    CREATE TABLE sel_renamed AS timeSeriesSelector(ts_renamed, 'up', $ARGS);
    RENAME TABLE ts_renamed TO ts_new_name;
"
reattach sel_renamed
error_of $CLIENT -q "SELECT count() FROM sel_renamed"

echo '--- (g) a fresh CREATE whose structure is inferred from the function still requires the source ---'
error_of $CLIENT -q "CREATE TABLE inferred_missing AS timeSeriesSelector(no_such_time_series_table, 'up', $ARGS)"
error_of $CLIENT -q "CREATE TABLE inferred_missing_pq AS prometheusQuery(no_such_time_series_table, 'up', time = 1000)"
error_of $CLIENT -q "CREATE TABLE inferred_missing_fam AS timeSeriesFindMetricFamilies(no_such_time_series_table)"

echo '--- (g2) a fresh CREATE with an explicit column list still requires the source ---'
error_of $CLIENT -q "CREATE TABLE explicit_columns ($SEL_COLUMNS) AS timeSeriesSelector(no_such_time_series_table, 'up', $ARGS)"

echo '--- (h) the tags target is dropped while the TimeSeries table survives ---'
# Version 9 is the last one that allows external target tables.
$CLIENT -mn -q "
    CREATE TABLE ts_tags_target (id UInt64, metric_name LowCardinality(String), tags Map(LowCardinality(String), String),
                                 min_time DateTime64(3), max_time DateTime64(3)) ENGINE = MergeTree() ORDER BY id;
    CREATE TABLE ts_samples_target (id UInt64, timestamp DateTime64(3), value Float64) ENGINE = MergeTree() ORDER BY (id, timestamp);
    CREATE TABLE ts_split ENGINE = TimeSeries SETTINGS version = 9 SAMPLES ts_samples_target TAGS ts_tags_target;
    CREATE TABLE sel_no_tags AS timeSeriesSelector(ts_split, 'up', $ARGS);
    DROP TABLE ts_tags_target SYNC;
"
reattach sel_no_tags
error_of $CLIENT -q "SELECT count() FROM sel_no_tags"

echo '--- (i) the whole database of the source is dropped ---'
$CLIENT -mn -q "
    CREATE DATABASE ${OTHER_DB};
    CREATE TABLE ${OTHER_DB}.ts ENGINE = TimeSeries;
    CREATE TABLE sel_no_database AS timeSeriesSelector(${OTHER_DB}.ts, 'up', $ARGS);
    DROP DATABASE ${OTHER_DB} SYNC;
"
reattach sel_no_database

echo '--- (l) the time bounds and the selector are still converted, so the checks that read them still fire ---'
$CLIENT -mn -q "
    CREATE TABLE ts_checks ENGINE = TimeSeries;
    CREATE TABLE ts_no_histograms ENGINE = TimeSeries SETTINGS version = 11;
"
error_of $CLIENT -q "SELECT * FROM timeSeriesSelector(ts_checks, 'up', min_time = 9999999999, max_time = 0)"
error_of $CLIENT -q "SELECT * FROM timeSeriesSelector(ts_checks, 'rate(up[5m])', $ARGS)"
error_of $CLIENT -q "SELECT * FROM timeSeriesSelector(ts_checks, 'up', min_time = 'not a time')"
error_of $CLIENT -q "SELECT * FROM timeSeriesSelector(ts_no_histograms, 'up', return_columns = 'id_histograms')"

echo '--- (l2) a table name that names nothing is reported ---'
error_of $CLIENT -q "SELECT * FROM timeSeriesSelector('', 'up', $ARGS)"
error_of $CLIENT -q "SELECT * FROM prometheusQuery('', 'up', time = 1000)"
error_of $CLIENT -q "SELECT * FROM prometheusQueryRange('', 'up', start_time = 1000, end_time = 1300, step = 60)"

echo '--- (n) a definition naming the table being replayed attaches, and the read reports the engine ---'
# The source is dropped and the selector takes its name, so the stored definition names itself.
$CLIENT -mn -q "
    CREATE TABLE ts_self ENGINE = TimeSeries;
    CREATE TABLE sel_self AS timeSeriesSelector(${CLICKHOUSE_DATABASE}.ts_self, 'up', $ARGS);
    DROP TABLE ts_self SYNC;
    RENAME TABLE sel_self TO ts_self;
"
reattach ts_self
error_of $CLIENT -q "SELECT count() FROM ts_self"

echo '--- (o) a real load replays every definition of a database at once ---'
# `ATTACH DATABASE` goes through the same `TablesLoader` as server startup, so unlike the sections above it
# replays under the loader's context, and it wires each load job to the table's own startup job.
$CLIENT -mn -q "
    CREATE DATABASE ${LOADER_DB};
    CREATE TABLE ${LOADER_DB}.ts_load ENGINE = TimeSeries;
    INSERT INTO ${LOADER_DB}.ts_load (metric_name, tags, samples) SELECT 'up', map('job', 'prometheus'), [(1000, 42)];
    CREATE TABLE ${LOADER_DB}.ts_load_gone ENGINE = TimeSeries;
    CREATE TABLE ${LOADER_DB}.sel_load AS timeSeriesSelector(${LOADER_DB}.ts_load, 'up', $ARGS);
    CREATE TABLE ${LOADER_DB}.pq_load AS prometheusQuery(${LOADER_DB}.ts_load, 'up', time = 1000);
    CREATE TABLE ${LOADER_DB}.sel_load_gone AS timeSeriesSelector(${LOADER_DB}.ts_load_gone, 'up', $ARGS);
    CREATE TABLE ${LOADER_DB}.fam_load_gone AS timeSeriesFindMetricFamilies(${LOADER_DB}.ts_load_gone);
    DROP TABLE ${LOADER_DB}.ts_load_gone SYNC;
    CREATE TABLE ${LOADER_DB}.ts_self_load ENGINE = TimeSeries;
    CREATE TABLE ${LOADER_DB}.sel_self_load AS timeSeriesSelector(${LOADER_DB}.ts_self_load, 'up', $ARGS);
    DROP TABLE ${LOADER_DB}.ts_self_load SYNC;
    RENAME TABLE ${LOADER_DB}.sel_self_load TO ${LOADER_DB}.ts_self_load;
"
$CLIENT -mn -q "DETACH DATABASE ${LOADER_DB}; ATTACH DATABASE ${LOADER_DB};" && echo 'attached database'
$CLIENT -q "SELECT 'sel_load', count() FROM ${LOADER_DB}.sel_load"
$CLIENT -q "SELECT 'pq_load', count() FROM ${LOADER_DB}.pq_load"
error_of $CLIENT -q "SELECT count() FROM ${LOADER_DB}.sel_load_gone"
error_of $CLIENT -q "SELECT count() FROM ${LOADER_DB}.fam_load_gone"
error_of $CLIENT -q "SELECT count() FROM ${LOADER_DB}.ts_self_load"
$CLIENT -q "DROP DATABASE ${LOADER_DB} SYNC"

echo '--- (p) without SHOW COLUMNS on the source a fresh call is refused, even with explicit columns ---'
# The user may create tables in its own database only, so it holds no grant on the source at all: any grant
# on a table also gives SHOW COLUMNS on it.
$CLIENT -mn -q "
    DROP USER IF EXISTS ${TEST_USER};
    CREATE DATABASE ${USER_DB};
    CREATE TABLE ts_p ENGINE = TimeSeries;
    INSERT INTO ts_p (metric_name, tags, samples) SELECT 'up', map('job', 'prometheus'), [(1000, 42)];
    CREATE TABLE ${USER_DB}.sel_p2 AS timeSeriesSelector(${CLICKHOUSE_DATABASE}.ts_p, 'up', $ARGS);
    DETACH TABLE ${USER_DB}.sel_p2;
    CREATE USER ${TEST_USER} IDENTIFIED WITH no_password;
    GRANT CREATE TABLE, DROP TABLE, SELECT ON ${USER_DB}.* TO ${TEST_USER};
    GRANT CREATE TEMPORARY TABLE ON *.* TO ${TEST_USER};
"
declare -A p_functions=(
    [p_sel]="timeSeriesSelector(${CLICKHOUSE_DATABASE}.ts_p, 'up', $ARGS)"
    [p_pq]="prometheusQuery(${CLICKHOUSE_DATABASE}.ts_p, 'up', time = 1000)"
    [p_pqr]="prometheusQueryRange(${CLICKHOUSE_DATABASE}.ts_p, 'up', start_time = 1000, end_time = 1300, step = 60)"
)
for t in p_sel p_pq p_pqr; do
    error_of $USER_CLIENT -q "DESCRIBE ${p_functions[$t]}"
    error_of $USER_CLIENT -q "CREATE TABLE ${USER_DB}.$t ($(columns_of "${p_functions[$t]}")) AS ${p_functions[$t]}"
done
error_of $USER_CLIENT -q "DESCRIBE timeSeriesSelector(${CLICKHOUSE_DATABASE}.no_such_time_series_table, 'up', $ARGS)"

echo '--- (p2) a replayed definition still checks SHOW COLUMNS, with the rights of the user replaying it ---'
error_of $USER_CLIENT -q "ATTACH TABLE ${USER_DB}.sel_p2"

echo '--- (p3) with SHOW COLUMNS on the source both work, and the read needs SELECT on it as well ---'
$CLIENT -q "GRANT SHOW COLUMNS ON ${CLICKHOUSE_DATABASE}.ts_p TO ${TEST_USER}"
$USER_CLIENT -q "ATTACH TABLE ${USER_DB}.sel_p2" && echo 'attached sel_p2'
for t in p_sel p_pq p_pqr; do
    $USER_CLIENT -q "CREATE TABLE ${USER_DB}.$t ($(columns_of "${p_functions[$t]}")) AS ${p_functions[$t]}" && echo "created $t"
done
$CLIENT -q "GRANT SELECT ON ${CLICKHOUSE_DATABASE}.* TO ${TEST_USER}"
for t in p_sel p_pq sel_p2; do
    $USER_CLIENT -q "SELECT '$t', count() FROM ${USER_DB}.$t"
done
$USER_CLIENT -q "SELECT 'p_pqr', sum(length(samples)) FROM ${USER_DB}.p_pqr"
$CLIENT -mn -q "DROP USER ${TEST_USER}; DROP DATABASE ${USER_DB} SYNC;"

echo '--- (q) a fresh call still resolves a temporary table of the session first ---'
# A TimeSeries table of the same name in the current database is shadowed by the temporary table.
$CLIENT -q "CREATE TABLE ts_shadowed ENGINE = TimeSeries"
error_of $CLIENT -mn -q "
    CREATE TEMPORARY TABLE ts_shadowed (x UInt8);
    CREATE TABLE q_shadowed ($SEL_COLUMNS) AS timeSeriesSelector(ts_shadowed, 'up', $ARGS);
"

# A stored table-function definition whose source is missing is exactly what this test creates, so it
# must not leave one behind for whatever runs next. No SYNC: a proxy whose materialization always
# throws still holds its table function, which a synchronous drop waits for.
$CLIENT -mn -q "
    DROP TABLE IF EXISTS sel, pq, pqr, fam, sel_renamed, sel_no_tags, sel_no_database, ts_self;
    DROP TABLE IF EXISTS ts_new_name, ts_split, ts_checks, ts_no_histograms, ts_p, ts_shadowed;
    DROP TABLE IF EXISTS ts_samples_target;
"
