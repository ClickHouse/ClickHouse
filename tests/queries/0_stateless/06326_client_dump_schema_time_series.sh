#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# shellcheck source=./04836_client_dump_schema.lib
. "$CUR_DIR"/04836_client_dump_schema.lib
exec < /dev/null

db="${D}_ts"
trap 'drop "$db"; rm -rf "$WORK"' EXIT

# Both the source and the views depend on `base`. Without the `TimeSeries` dependency the views sort first.
run "
SET enable_time_series_table = 1;
CREATE DATABASE $db;
CREATE TABLE $db.base (id UInt64) ENGINE = Memory;
CREATE TABLE $db.zzz_src
(
    metric_name String DEFAULT toString(1 IN $db.base),
    tags Map(String, String),
    samples Array(Tuple(DateTime64(3), Float64))
) ENGINE = TimeSeries;
CREATE MATERIALIZED VIEW $db.aaa_tags ENGINE = Memory AS
    SELECT count() AS n FROM $db.base AS b CROSS JOIN timeSeriesTags('$db', concat('zzz_', 'src')) AS t;
CREATE MATERIALIZED VIEW $db.aaa_samples ENGINE = Memory AS
    SELECT count() AS n FROM $db.base AS b CROSS JOIN timeSeriesSamples(concat('$db.', 'zzz_src')) AS s;
-- Explicit columns let us check the stored arguments without running a PromQL query.
CREATE VIEW $db.aaa_selector (n UInt64) AS
    SELECT count() AS n FROM timeSeriesSelector(selector = 'm', table = concat('zzz_', 'src'), database = '$db');
CREATE VIEW $db.aaa_range (n UInt64) AS
    SELECT count() AS n FROM prometheusQueryRange(concat('$db.', 'zzz_src'), 'm', 0, 10, 1);
-- The opaque name could refer to any table except a dependent of this view.
CREATE MATERIALIZED VIEW $db.mmm_unknown ENGINE = Memory AS
    SELECT count() AS n FROM $db.base AS b CROSS JOIN timeSeriesTags('$db', reverse(reverse('zzz_src'))) AS t;
CREATE MATERIALIZED VIEW $db.aaa_child ENGINE = Memory AS SELECT sum(n) AS s FROM $db.mmm_unknown;
"

round_trip "$db" --enable_time_series_table=1
heads "$WORK/dump.sql"
normalize < "$WORK/dump.err"
