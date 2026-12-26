#!/usr/bin/env bash
# Tags: atomic-database

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The first refresh runs right after the view is created, also if the period is longer than the time since 1970.
# https://github.com/ClickHouse/ClickHouse/issues/146899

# Every view uses APPEND, so its number of rows is the number of its refreshes.
$CLICKHOUSE_CLIENT -q "
    create table src (x Int64) engine MergeTree order by x;
    insert into src values (1);
    create materialized view after_year refresh after 100 year
        append (x Int64) engine MergeTree order by x as select x from src;
    create materialized view every_year refresh every 100 year
        append (x Int64) engine MergeTree order by x as select x from src;
    create materialized view every_offset refresh every 100 year offset 60 year
        append (x Int64) engine MergeTree order by x as select x from src;
    create materialized view every_second refresh every 10000000000000000000 second
        append (x Int64) engine MergeTree order by x as select x from src;
    -- The same schedules without the first refresh.
    create materialized view every_year_empty refresh every 100 year
        append (x Int64) engine MergeTree order by x empty as select x from src;
    create materialized view every_offset_empty refresh every 100 year offset 60 year
        append (x Int64) engine MergeTree order by x empty as select x from src;
    create materialized view every_second_empty refresh every 10000000000000000000 second
        append (x Int64) engine MergeTree order by x empty as select x from src;
    -- The aggregate keeps the throw at execution time.
    create materialized view every_year_fails refresh every 100 year settings refresh_retries = 0
        append (x Int64) engine MergeTree order by x
        as select toInt64(count()) + throwIf(count() > 0, 'boom') as x from src;"

# A view that refreshes in a loop never becomes Scheduled.
wait_until_scheduled()
{
    for _ in {1..300}
    do
        [ "$($CLICKHOUSE_CLIENT -q "
            select count() from system.view_refreshes
            where database = currentDatabase() and status != 'Scheduled'")" == 0 ] && break
        sleep 0.2
    done
}

wait_until_scheduled
echo '-- status, refreshed, failed'
$CLICKHOUSE_CLIENT -q "
    select view, status, last_success_time is not null, exception like '%boom%' from system.view_refreshes
    where database = currentDatabase() order by view"
echo '-- number of refreshes'
$CLICKHOUSE_CLIENT -q "
    select 'after_year', count() from after_year;
    select 'every_year', count() from every_year;
    select 'every_offset', count() from every_offset;
    select 'every_second', count() from every_second;"
echo '-- the first refresh, successful or not, does not skip the next timeslot'
$CLICKHOUSE_CLIENT -q "
    select extract(view, '^every_[a-z]+') as schedule, count(), uniqExact(next_refresh_time) from system.view_refreshes
    where database = currentDatabase() and view like 'every%' group by schedule order by schedule"

echo '-- a manual refresh is not followed by another one'
$CLICKHOUSE_CLIENT -q "system refresh view every_year; system wait view every_year;"
wait_until_scheduled
$CLICKHOUSE_CLIENT -q "
    select status from system.view_refreshes where database = currentDatabase() and view = 'every_year';
    select count() from every_year;"

echo '-- the same if the clock went back before the manual refresh'
$CLICKHOUSE_CLIENT -q "
    system test view every_year set fake time '2020-01-01 00:00:00';
    system test view every_offset set fake time '2020-01-01 00:00:00';
    system refresh view every_year;
    system refresh view every_offset;
    system wait view every_year;
    system wait view every_offset;"
wait_until_scheduled
$CLICKHOUSE_CLIENT -q "
    select view, status from system.view_refreshes
    where database = currentDatabase() and view in ('every_year', 'every_offset') order by view;
    select 'every_year', count() from every_year;
    select 'every_offset', count() from every_offset;"

echo '-- the same if the manual refresh is the first one, here of a view that waits for a missing dependency'
$CLICKHOUSE_CLIENT -q "
    create materialized view manual_first refresh every 100 year depends on missing
        append (x Int64) engine MergeTree order by x as select x from src;
    system refresh view manual_first;
    system wait view manual_first;
    alter table manual_first modify refresh every 100 year append;"
wait_until_scheduled
$CLICKHOUSE_CLIENT -q "
    select status from system.view_refreshes where database = currentDatabase() and view = 'manual_first';
    select count() from manual_first;"

echo '-- a dependent view waits for the first refresh of its dependency'
$CLICKHOUSE_CLIENT -q "
    create table dep_target (x Int64) engine MergeTree order by x;
    -- dep cannot refresh while its own dependency is missing.
    create materialized view dep refresh every 100 year depends on missing append to dep_target as select x from src;
    create materialized view dependent refresh every 10 year depends on dep
        append (c UInt64) engine MergeTree order by c as select count() as c from dep_target;"
for _ in {1..300}
do
    [ "$($CLICKHOUSE_CLIENT -q "
        select count() from system.view_refreshes
        where database = currentDatabase() and view = 'dependent'
            and status in ('WaitingForDependencies', 'Scheduled')")" == 1 ] && break
    sleep 0.2
done
$CLICKHOUSE_CLIENT -q "
    select status, (select count() from dependent) from system.view_refreshes
    where database = currentDatabase() and view = 'dependent';
    alter table dep modify refresh every 100 year append;"
wait_until_scheduled
$CLICKHOUSE_CLIENT -q "
    select status from system.view_refreshes where database = currentDatabase() and view = 'dependent';
    select c from dependent;"

$CLICKHOUSE_CLIENT -q "
    drop table dependent;
    drop table dep;
    drop table dep_target;
    drop table after_year;
    drop table every_year;
    drop table every_offset;
    drop table every_second;
    drop table every_year_empty;
    drop table every_offset_empty;
    drop table every_second_empty;
    drop table every_year_fails;
    drop table manual_first;
    drop table src;"
