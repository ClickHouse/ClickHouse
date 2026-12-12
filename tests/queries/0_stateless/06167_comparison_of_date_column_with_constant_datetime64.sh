#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A column of `Date` or `DateTime` is compared with a constant `DateTime64` without the conversion of every value:
# the conversion does not decrease, so the values that are less than the constant, equal to it and greater than it
# are three ranges of the values of the type, and the column is compared with the two boundaries between them.
# The result must be what the comparison of the converted column gives: for every date, in time zones where days
# are skipped or do not start at midnight, for constants at the starts of such days and next to them, for every
# comparison and both orders of the arguments.

# The test is one run of the client with few queries and few function calls in them: the time of a test
# in the flaky check is the time of the analysis of its queries.

# The number of rows where the comparisons of the column `d` with the constant $1 differ from the same comparisons
# of the column converted in advance, `e`: the six comparisons, with the column on the left and on the right.
function mismatches()
{
    local column="" converted=""
    for op in '=' '!=' '<' '<=' '>' '>='
    do
        column="${column}${column:+, }d ${op} $1, $1 ${op} d"
        converted="${converted}${converted:+, }e ${op} $1, $1 ${op} e"
    done
    echo "sum([${column}] != [${converted}])"
}

# The constants $3... of the scale $1 in the time zone $2 as `c1`, `c2`, ..., and the array of `mismatches` for them.
function constants_and_mismatches()
{
    local scale=$1 time_zone=$2 constants="" sums="" i=0
    shift 2
    for constant in "$@"
    do
        i=$((i + 1))
        constants="${constants}${constants:+, }toDateTime64('${constant}', ${scale}, '${time_zone}') AS c${i}"
        sums="${sums}${sums:+, }$(mismatches "c${i}")"
    done
    echo "WITH ${constants} SELECT [${sums}] AS mismatches"
}

# Every date with the constants $3... of the scale $1 in the time zone $2. Nothing is printed unless a comparison
# differs. `decreases` is what all of it relies on: the start of a day is not before the start of the previous day.
function every_date()
{
    echo "SELECT '$2', $1, mismatches, decreases FROM
        (
            $(constants_and_mismatches "$@"), sum(e > next) AS decreases
            FROM
            (
                SELECT
                    toDate(number) AS d,
                    toDateTime64(d, $1, '$2') AS e,
                    toDateTime64(toDate(least(number + 1, 65535)), $1, '$2') AS next
                FROM numbers(65536)
            )
        )
        WHERE arraySum(mismatches) != 0 OR decreases != 0;"
}

# Pseudorandom values of `DateTime`, the ones next to a constant and the ends of the range,
# with the constants $2... of the scale $1.
function date_times()
{
    echo "SELECT $1, mismatches FROM
        (
            $(constants_and_mismatches "$1" UTC "${@:2}")
            FROM
            (
                SELECT toDateTime(seconds, 'Asia/Kolkata') AS d, toDateTime64(d, $1, 'UTC') AS e
                FROM
                (
                    SELECT intHash32(number) AS seconds FROM numbers(50000)
                    UNION ALL SELECT toUInt32(1373760000 - 500 + number) FROM numbers(1000)
                    UNION ALL SELECT toUInt32(number) FROM numbers(10)
                    UNION ALL SELECT toUInt32(4294967295 - number) FROM numbers(10)
                )
            )
        )
        WHERE arraySum(mismatches) != 0;"
}

# How many values of `d` are less than the constant $1, equal to it and greater than it, with every comparison.
function ranges()
{
    echo "WITH toDateTime64('$1', 9, 'UTC') AS c
        SELECT c, sum(d < c), sum(d <= c), sum(d = c), sum(d != c), sum(d >= c), sum(d > c),
            sum(c > d), sum(c >= d), sum(c = d), sum(c != d), sum(c <= d), sum(c < d)"
}

{
    echo "SELECT 'Every date';"
    for time_zone in UTC Asia/Kolkata Pacific/Apia Pacific/Kiritimati America/Sao_Paulo Africa/Monrovia Asia/Tehran \
        Australia/Lord_Howe Europe/Moscow Etc/GMT+12 America/Havana Asia/Beirut
    do
        # The start of the first date, the start of the second date (the first two dates start together
        # in the time zones to the east of UTC), the start of a usual date, a moment after it, the start of the last date.
        constants=('1970-01-01 00:00:00' '1970-01-02 00:00:00' '2013-07-14 00:00:00' '2013-07-14 00:00:00.001' '2149-06-06 00:00:00')
        case $time_zone in
            # Before the first date and after the start of the last one.
            UTC) constants+=('1900-01-01 00:00:00' '1969-12-31 23:59:59.999' '2149-06-06 00:00:00.001' '2200-01-01 00:00:00') ;;
            # The day 2011-12-30 was skipped: it starts together with the next one.
            Pacific/Apia) constants+=('2011-12-29 23:59:59.999' '2011-12-30 00:00:00' '2011-12-30 12:00:00' '2011-12-31 00:00:00') ;;
            # The day 1994-12-31 was skipped.
            Pacific/Kiritimati) constants+=('1994-12-31 12:00:00' '1995-01-01 00:00:00') ;;
            # The day 2018-11-04 started at 01:00.
            America/Sao_Paulo) constants+=('2018-11-04 00:00:00' '2018-11-04 00:59:59.999' '2018-11-04 01:00:00') ;;
            # The day 1972-01-07 started at 00:30.
            Africa/Monrovia) constants+=('1972-01-07 00:00:00' '1972-01-07 00:30:00') ;;
        esac
        every_date 9 "$time_zone" "${constants[@]}"
    done
    # The other scales.
    for scale in 0 3
    do
        every_date "$scale" UTC '1970-01-01 00:00:00' '2013-07-14 00:00:00' '2149-06-06 00:00:00' '2200-01-01 00:00:00'
    done

    echo "SELECT 'DateTime';"
    date_times 9 '1900-01-01 00:00:00' '1969-12-31 23:59:59.999' '1970-01-01 00:00:00' '1970-01-01 00:00:00.001' \
        '2013-07-13 23:59:59.999' '2013-07-14 00:00:00' '2013-07-14 00:00:00.001' '2106-02-07 06:28:14.999' \
        '2106-02-07 06:28:15' '2106-02-07 06:28:15.001' '2106-02-07 06:28:16' '2200-01-01 00:00:00'
    for scale in 0 3
    do
        date_times "$scale" '1970-01-01 00:00:00' '2013-07-14 00:00:00' '2106-02-07 06:28:15' '2200-01-01 00:00:00'
    done

    echo "SELECT 'The ranges';"
    # The dates: a constant at the start of a day, inside a day, before the first date, at the last date, after it.
    for constant in '2013-07-14 00:00:00' '2013-07-14 12:00:00' '1969-12-31 23:59:59.999999999' '2149-06-06 00:00:00' '2149-06-06 00:00:00.000000001'
    do
        echo "$(ranges "$constant") FROM (SELECT toDate(number) AS d FROM numbers(65536));"
    done
    # The same for `DateTime`, where the values are the seconds around the constant.
    for constant in '2013-07-14 00:00:00' '2013-07-14 00:00:00.5' '1969-12-31 23:59:59.999999999' '2106-02-07 06:28:15' '2106-02-07 06:28:15.000000001'
    do
        echo "$(ranges "$constant")
            FROM
            (
                SELECT toDateTime(seconds, 'UTC') AS d
                FROM (SELECT toUInt32(1373760000 - 500 + number) AS seconds FROM numbers(1000) UNION ALL SELECT 0 UNION ALL SELECT 4294967295)
            );"
    done
    # Two dates that start together are both equal to the constant.
    echo "WITH toDateTime64('2011-12-31 00:00:00', 9, 'Pacific/Apia') AS c
        SELECT sum(d < c), sum(d = c), sum(d > c), sum(c != d), groupArrayIf(d, d = c) FROM (SELECT toDate(number) AS d FROM numbers(65536));"

    echo "SELECT 'Other forms of the arguments';"
    echo "WITH toDateTime64('2013-07-14 00:00:00', 7, 'UTC') AS c
        SELECT
            sum(d >= c) AS plain,
            sum(toNullable(d) >= c) AS nullable_column,
            sum(toLowCardinality(d) >= c) AS low_cardinality_column,
            sum(d >= toNullable(c)) AS nullable_constant,
            sum(d >= parseDateTime64BestEffortOrNull('2013-07-14', 7, 'UTC')) AS parsed_constant,
            sum(d >= materialize(c)) AS not_a_constant,
            sum(d >= CAST(NULL AS Nullable(DateTime64(7, 'UTC')))) AS null_constant,
            sum(d >= toDateTime64('2013-07-14 00:00:00', 7, 'Asia/Kolkata')) AS another_time_zone
        FROM (SELECT toDate(number) AS d FROM numbers(65536))
        FORMAT Vertical;"
    echo "SELECT toDate('2013-07-14') >= toDateTime64('2013-07-14 00:00:00', 7, 'UTC'), toDate('2013-07-13') >= toDateTime64('2013-07-14 00:00:00', 7, 'UTC');"

    echo "SELECT 'A table';"
    echo "CREATE TABLE test (date Date, time DateTime('UTC')) ENGINE = MergeTree ORDER BY date;
        INSERT INTO test SELECT toDate('2013-07-01') + number % 31, toDateTime('2013-07-01 00:00:00', 'UTC') + number * 300 FROM numbers(8928);
        SELECT count() FROM test WHERE date >= toDateTime64('2013-07-14 00:00:00', 9, 'UTC') AND date <= toDateTime64('2013-07-15 00:00:00', 9, 'UTC');
        SELECT count() FROM test WHERE time >= toDateTime64('2013-07-14 00:00:00', 9, 'UTC') AND time <= toDateTime64('2013-07-15 00:00:00', 9, 'UTC');
        SELECT count() FROM test WHERE toDateTime64('2013-07-14 00:00:00.5', 3, 'UTC') < time AND toDateTime64('2013-07-15 00:00:00.5', 3, 'UTC') > time;
        SELECT count() FROM test PREWHERE date = toDateTime64('2013-07-14 00:00:00', 9, 'UTC') WHERE time != toDateTime64('2013-07-14 00:00:00', 9, 'UTC');
        DROP TABLE test;"
} | $CLICKHOUSE_CLIENT
