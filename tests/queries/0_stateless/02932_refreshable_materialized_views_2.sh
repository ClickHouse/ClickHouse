#!/usr/bin/env bash
# Tags: atomic-database, memory-engine, long, no-msan, no-random-detach
# Tag no-random-detach: a refresh of the materialized view runs in the background and fails when a table it uses is
#   detached at that moment

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Set session timezone to UTC to make all DateTime formatting and parsing use UTC, because refresh
# scheduling is done in UTC.
CLICKHOUSE_CLIENT="`echo "$CLICKHOUSE_CLIENT" | sed 's/--session_timezone[= ][^ ]*//g'`"
CLICKHOUSE_CLIENT="`echo "$CLICKHOUSE_CLIENT --allow_materialized_view_with_bad_select=0 --session_timezone Etc/UTC"`"

# system.view_refreshes briefly reports the transient internal state 'Scheduling' between
# state transitions of the refresh task. Use this helper for SELECTs that read the status
# column: it retries until no row reports 'Scheduling'.
query_no_scheduling() {
    local out
    while clickhouse_test_time_left
    do
        out=$($CLICKHOUSE_CLIENT -q "$1")
        if ! grep -qE $'(^|\t)Scheduling(\t|$)' <<< "$out"; then
            echo "$out"
            return
        fi
        sleep 0.2
    done
}

$CLICKHOUSE_CLIENT -q "create view refreshes as select * from system.view_refreshes where database = '$CLICKHOUSE_DATABASE' order by view"


# Select from a table that doesn't exist, get an exception.
$CLICKHOUSE_CLIENT -q "
    create table src (x Int8) engine Memory as select 1;
    create materialized view rmv_c refresh every 1 second (x Int64) engine Memory empty as select * from src;
    drop table src;"
while [ "`$CLICKHOUSE_CLIENT -q "select exception == '' from refreshes -- $LINENO" | xargs`" != '0' ]
do
    clickhouse_test_time_left || exit 1
    sleep 0.5
done
# Check exception, create src, expect successful refresh.
$CLICKHOUSE_CLIENT -q "
    select '<19: exception>', exception ilike '%UNKNOWN_TABLE%' ? '1' : exception from refreshes where view = 'rmv_c';
    create table src (x Int64) engine Memory as select 1;
    system refresh view rmv_c;
    system wait view rmv_c;"
# Rename table.
$CLICKHOUSE_CLIENT -q "
    select '<20: unexception>', * from rmv_c;
    rename table rmv_c to rmv_d;
    select '<21: rename>', * from rmv_d;
    select '<22: rename>', view, last_success_time is null from refreshes;"

# Do various things during a refresh.
# First make a nonempty view.
$CLICKHOUSE_CLIENT -q "
    drop table rmv_d;
    truncate src;
    insert into src values (1);
    create materialized view rmv_e refresh every 1 second (x Int64) engine MergeTree order by x as select x + sleepEachRow(1) as x from src settings max_block_size = 1, max_threads = 1;
    system wait view rmv_e;"
# Stop refreshes.
$CLICKHOUSE_CLIENT -q "
    select '<23: simple refresh>', * from rmv_e;
    system stop view rmv_e;"
while [ "`$CLICKHOUSE_CLIENT -q "select status from refreshes -- $LINENO" | xargs`" != 'Disabled' ]
do
    clickhouse_test_time_left || exit 1
    sleep 0.5
done
# Make refreshes slow, wait for a slow refresh to start. (We stopped refreshes first to make sure
# we wait for a slow refresh, not a previous fast one.)
$CLICKHOUSE_CLIENT -q "
    insert into src select * from numbers(20) settings max_block_size=1;
    system start view rmv_e;"
while [ "`$CLICKHOUSE_CLIENT -q "select status from refreshes -- $LINENO" | xargs`" != 'Running' ]
do
    clickhouse_test_time_left || exit 1
    sleep 0.5
done
# Rename.
$CLICKHOUSE_CLIENT -q "
    rename table rmv_e to rmv_f;
    select '<24: rename during refresh>', * from rmv_f;"
query_no_scheduling "select '<25: rename during refresh>', view, status from refreshes where view = 'rmv_f'"
$CLICKHOUSE_CLIENT -q "alter table rmv_f modify refresh after 10 year settings refresh_retries = 0;"
$CLICKHOUSE_CLIENT -q "system refresh view rmv_f;"
while [ "`$CLICKHOUSE_CLIENT -q "select status from refreshes where view = 'rmv_f' -- $LINENO" | xargs`" != 'Running' ]
do
    clickhouse_test_time_left || exit 1
    sleep 0.5
done
# Drop.
$CLICKHOUSE_CLIENT -q "drop table rmv_f;"
query_no_scheduling "select '<28: drop during refresh>', view, status from refreshes"
$CLICKHOUSE_CLIENT -q "select '<28: drop during refresh>', countIf(name like '%tmp%'), countIf(name like '%.inner%') from system.tables where database = currentDatabase()"

# Try OFFSET and RANDOMIZE FOR. The offset is within half the spread on either side of the timeslot. Two views draw
# independent offsets: an offset in [0, 1 s) does not show in the DateTime next_refresh_time (about once in 350k draws).
$CLICKHOUSE_CLIENT -q "
    create materialized view rmv_g refresh every 1 week offset 3 day 4 hour randomize for 4 day 1 hour (x Int64) engine Memory empty as select 42 as x;
    create materialized view rmv_gg refresh every 1 week offset 3 day 4 hour randomize for 4 day 1 hour (x Int64) engine Memory empty as select 42 as x;
    show create rmv_g;
    system test view rmv_g set fake time '2090-02-02 15:30:13';
    system test view rmv_gg set fake time '2090-02-02 15:30:13';"
while [ "`$CLICKHOUSE_CLIENT -q "select countIf(next_refresh_time > '2089-01-01') from refreshes -- $LINENO" | xargs`" != '2' ]
do
    clickhouse_test_time_left || exit 1
    sleep 0.5
done
$CLICKHOUSE_CLIENT -q "
    with '2090-02-09 04:00:00'::DateTime as expected
    select '<29: randomize>', min(abs(next_refresh_time::Int64 - expected::Int64) <= 3600*(24*4+1)/2), max(next_refresh_time != expected) from refreshes;"
# The offset is drawn once per timeslot, not on every scheduling pass: the pass reruns on every timer
# tick, and redrawing would keep moving next_refresh_time so nothing could tell when a refresh is due.
first_next_refresh_time=$($CLICKHOUSE_CLIENT -q "select next_refresh_time from refreshes where view = 'rmv_g' -- $LINENO")
sleep 1
$CLICKHOUSE_CLIENT -q "
    select '<29: randomize stable>', next_refresh_time == '$first_next_refresh_time'::DateTime from refreshes where view = 'rmv_g';"

# Send data 'TO' an existing table.
# Reading `dest` while auto-refreshes run concurrently: the `EXCHANGE` + `DROP` race
# makes the name `dest` resolve to a UUID that is briefly stale; the fallback in
# `IdentifierResolver` retries by name and resolves to the freshly exchanged-in target.
$CLICKHOUSE_CLIENT -q "
    drop table rmv_g;
    drop table rmv_gg;
    create table dest (x Int64) engine MergeTree order by x;
    truncate src;
    insert into src values (1);
    create materialized view rmv_h refresh every 1 second to dest as select x*10 as x from src;
    create materialized view rmv_hh refresh every 2 second to dest as select x from src; -- { serverError BAD_ARGUMENTS }
    show create rmv_h;
    system wait view rmv_h;
    system stop view rmv_h;"
while [ "`$CLICKHOUSE_CLIENT -q "select status from refreshes where view = 'rmv_h' -- $LINENO" | xargs`" != 'Disabled' ]
do
    clickhouse_test_time_left || exit 1
    sleep 0.5
done
$CLICKHOUSE_CLIENT -q "
    select '<30: to existing table>', * from dest;
    insert into src values (2);
    system start view rmv_h;"
while [ "`$CLICKHOUSE_CLIENT -q "select count() from dest -- $LINENO" | xargs`" != '2' ]
do
    clickhouse_test_time_left || exit 1
    sleep 0.5
done
# Stop auto-refreshes again before the final read+drop to avoid the same
# atomic-exchange race (UNKNOWN_TABLE on dest during a concurrent refresh).
$CLICKHOUSE_CLIENT -q "system stop view rmv_h;"
while [ "`$CLICKHOUSE_CLIENT -q "select status from refreshes where view = 'rmv_h' -- $LINENO" | xargs`" != 'Disabled' ]
do
    clickhouse_test_time_left || exit 1
    sleep 0.5
done
$CLICKHOUSE_CLIENT -q "
    select '<31: to existing table>', * from dest;
    drop table dest;
    drop table rmv_h;"

# Retries.
$CLICKHOUSE_CLIENT -q "
    create materialized view rmv_h2 refresh after 1 year settings refresh_retries = 10 (x Int64) engine Memory as select x*10 + throwIf(x % 2 == 0) as x from src;"
$CLICKHOUSE_CLIENT -q "system wait view rmv_h2; -- { serverError REFRESH_FAILED }"
$CLICKHOUSE_CLIENT -q "
    select '<31.5: will retry>', exception != '', retry > 0 from refreshes;
    create table src2 empty as src;
    insert into src2 values (1);
    exchange tables src and src2;
    drop table src2;"
while [ "`$CLICKHOUSE_CLIENT -nq "select status, retry from refreshes where view = 'rmv_h2' -- $LINENO" | xargs`" != 'Scheduled 0' ]
do
    clickhouse_test_time_left || exit 1
    sleep 0.5
done
$CLICKHOUSE_CLIENT -q "
    select '<31.6: did retry>', x from rmv_h2;
    drop table rmv_h2"

# EMPTY
$CLICKHOUSE_CLIENT -q "
    create materialized view rmv_i refresh after 1 year engine Memory empty as select number as x from numbers(2);
    system wait view rmv_i;
    create materialized view rmv_j refresh after 1 year engine Memory as select number as x from numbers(2);"
while [ "`$CLICKHOUSE_CLIENT -q "select sum(last_success_time is null) from refreshes -- $LINENO" | xargs`" == '2' ]
do
    clickhouse_test_time_left || exit 1
    sleep 0.5
done
query_no_scheduling "select '<32: empty>', view, status, last_success_time is null, retry from refreshes order by view"
$CLICKHOUSE_CLIENT -q "
    drop table rmv_i;
    drop table rmv_j;"

# APPEND
$CLICKHOUSE_CLIENT -q "
    create materialized view rmv_k refresh every 10 year append (x Int64) engine Memory empty as select x*10 as x from src;
    select '<33: append>', * from rmv_k;
    system refresh view rmv_k;
    system wait view rmv_k;
    select '<34: append>', * from rmv_k;
    truncate table src;
    insert into src values (2), (3);
    system refresh view rmv_k;
    system wait view rmv_k;
    select '<35: append>', * from rmv_k order by x;"
# ALTER to non-APPEND
$CLICKHOUSE_CLIENT -q "
    alter table rmv_k modify refresh every 10 year; -- { serverError NOT_IMPLEMENTED }"
$CLICKHOUSE_CLIENT -q "
    drop table rmv_k;
    truncate table src;"

# APPEND + TO + regular materialized view reading from it.
$CLICKHOUSE_CLIENT -q "
    create table mid (x Int64) engine MergeTree order by x;
    create materialized view rmv_l refresh every 10 year append to mid empty as select x*10 as x from src;
    create materialized view rmv_m (x Int64) engine Memory as select x*10 as x from mid;
    insert into src values (1);
    system refresh view rmv_l;
    system wait view rmv_l;
    select '<37: append chain>', * from rmv_m;
    insert into src values (2);
    system refresh view rmv_l;
    system wait view rmv_l;
    select '<38: append chain>', * from rmv_m order by x;
    drop table rmv_l;
    drop table rmv_m;
    drop table mid;"

# Failing to create inner table.
$CLICKHOUSE_CLIENT --create_table_empty_primary_key_by_default 0 -q "
    create materialized view rmv_n refresh every 1 second (x Int64) engine MergeTree as select 1 as x from numbers(2); -- { serverError BAD_ARGUMENTS }"
$CLICKHOUSE_CLIENT -q "
    create materialized view rmv_n refresh every 1 second (x Int64) engine MergeTree order by x as select 1 as x from numbers(2);
    drop table rmv_n;"

# Reading from table that doesn't exist yet.
$CLICKHOUSE_CLIENT -q "
    create materialized view rmv_o refresh every 1 second (x Int64) engine Memory as select x from nonexist; -- { serverError UNKNOWN_TABLE }
    create materialized view rmv_o (x Int64) engine Memory as select x from nonexist; -- { serverError UNKNOWN_TABLE }
    create materialized view rmv_o (x Int64) engine Memory as select x from nope.nonexist; -- { serverError UNKNOWN_DATABASE }
    create materialized view rmv_o refresh every 1 second (x Int64) engine Memory as select x from nope.nonexist settings allow_materialized_view_with_bad_select = 1;
    drop table rmv_o;"

$CLICKHOUSE_CLIENT -q "
    create materialized view rmv_o refresh every 1 second append (number UInt64) engine Memory as select number from numbers(2);
    system wait view rmv_o;
    select '<39: append>', count() % 2, count() > 0, sum(number) > 0, sum(number)*2 - count() from rmv_o;
    drop table rmv_o;"

$CLICKHOUSE_CLIENT -q "
    drop table refreshes;"
