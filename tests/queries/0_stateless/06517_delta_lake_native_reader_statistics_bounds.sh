#!/usr/bin/env bash
# Tags: no-fasttest, no-msan
# Tag no-fasttest: the Delta Lake kernel (Rust) is not built in the fast test.
# Tag no-msan: the Delta Lake kernel (Rust) is not built with MSan, so `deltaLakeLocal` is absent.

# The `stats` of an `add` action hold the minimum and the maximum value of a column as JSON (Delta Lake protocol,
# "Per-file Statistics"). The native reader of the transaction log (`enable_delta_lake_native_metadata_reader`) turns
# them into the bounds of the values in the data file and skips the file when the condition cannot be true inside them
# (`delta_lake_enable_engine_predicate`).
#
# A value that cannot be a bound of the column must leave the file unskipped: a number where the type of the column
# needs text and text where it needs a number, a date before the Gregorian calendar (the values of that time in the
# statistics and in the data file can differ, see `MIN_RELIABLE_DAY`), a value outside the range of the type. A value
# that can be a bound must be converted exactly, including the scale of a decimal and the widening of a `float` column
# to `double` (the statistics have the shortest text that reads back as the value, which for a `float` is not the
# nearest `double`). Either way a row that the condition matches must stay in the result: for every column below the
# count with the file skipping is the count without it.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
set -e

# A column per case: name | Delta type | ClickHouse type | the value in the data file | the minimum and the maximum in
# the statistics | a value the row has | a value it does not have.
columns=(
    # Not a bound: the statistics have text where the type of the column is a number.
    "int_text|long|Int64|1|\"9\"|1|2"
    "dbl_text|double|Float64|1.5|\"9.5\"|1.5|2.5"
    "dec_text|decimal(9,2)|Decimal32(2)|1.5|\"9.5\"|1.5|2.5"
    # Not a bound: a number where the type of the column is a date or a timestamp, and unparsable text.
    "date_int|date|Date32|'2020-01-01'|20|'2020-01-01'|'2021-01-01'"
    "ts_text|timestamp_ntz|DateTime64(6)|'2020-01-01 00:00:00'|\"nope\"|'2020-01-01 00:00:00'|'2021-01-01 00:00:00'"
    # Not a bound: a date before 1900, and a value that the decimal type cannot hold (its maximum is about 1e28).
    "date_old|date|Date32|'1800-06-01'|\"1800-01-01\"|'1800-06-01'|'1801-01-01'"
    "dec_wide|decimal(38,10)|Decimal128(10)|1.5|1e30|toDecimal128('1.5', 10)|toDecimal128('2.5', 10)"
    # A bound, which must be converted exactly: a whole number, a fraction, a date, a timestamp.
    "dbl_int|double|Float64|2|2|2|3"
    "dec_int|decimal(9,2)|Decimal32(2)|2|2|2|3"
    "dec_frac|decimal(18,4)|Decimal64(4)|2.5|2.5|2.5|3.5"
    "date_text|date|Date32|'2020-01-01'|\"2020-01-01\"|'2020-01-01'|'2021-01-01'"
    "ts_ok|timestamp_ntz|DateTime64(6)|'2020-01-01 00:00:00'|\"2020-01-01T00:00:00.000Z\"|'2020-01-01 00:00:00'|'2021-01-01 00:00:00'"
    # A bound of a `float` column, and of a `double` column whose data file was written when it was a `float`.
    "flt|float|Float32|0.1|0.1|toFloat32(0.1)|toFloat32(0.2)"
    "dbl_widened|double|Float64|0.10000000149011612|0.1|CAST(toFloat32(0.1) AS Float64)|0.2"
)

DIR="${CLICKHOUSE_TMP:?}/${CLICKHOUSE_TEST_UNIQUE_NAME:?}"
rm -rf "$DIR"
mkdir -p "$DIR/_delta_log"

structure= values= fields= bounds= nulls= queries=
for column in "${columns[@]}"
do
    IFS='|' read -r name delta_type ch_type value stat match other <<< "$column"
    structure+="${structure:+, }$name $ch_type"
    values+="${values:+, }$value"
    fields+="${fields:+,}"'{"name":"'"$name"'","type":"'"$delta_type"'","nullable":true,"metadata":{}}'
    bounds+="${bounds:+,}"'"'"$name"'":'"$stat"
    nulls+="${nulls:+,}"'"'"$name"'":0'
    for skipping in 1 0
    do
        for kind in match other
        do
            [ "$kind" = match ] && expression=$match || expression=$other
            queries+="SELECT '$name', $skipping, '$kind', count() FROM deltaLakeLocal('$DIR') WHERE $name = $expression"
            queries+=" SETTINGS delta_lake_enable_engine_predicate = $skipping;"
        done
    done
done

# UTC here as well as in the read below: a `DateTime64` without an explicit time zone takes the one of the session, so
# without this the timestamp of the data file would be the ambient time zone of the process and the read would be UTC.
$CLICKHOUSE_LOCAL --session_timezone UTC \
    -q "INSERT INTO FUNCTION file('$DIR/data.parquet', Parquet, '$structure') VALUES ($values)"

# The schema and the statistics are embedded in the actions of the transaction log as JSON strings.
SCHEMA='{"type":"struct","fields":['"$fields"']}'
STATS='{"numRecords":1,"minValues":{'"$bounds"'},"maxValues":{'"$bounds"'},"nullCount":{'"$nulls"'}}'
SIZE=$(wc -c < "$DIR/data.parquet" | tr -d ' ')
$CLICKHOUSE_LOCAL --param_schema "$SCHEMA" --param_stats "$STATS" --param_size "$SIZE" -q "
    SELECT '{\"protocol\":{\"minReaderVersion\":1,\"minWriterVersion\":4}}'
    UNION ALL
    SELECT concat('{\"metaData\":{\"id\":\"t\",\"format\":{\"provider\":\"parquet\",\"options\":{}},\"schemaString\":',
        toJSONString({schema:String}), ',\"partitionColumns\":[],\"configuration\":{}}}')
    UNION ALL
    SELECT concat('{\"add\":{\"path\":\"data.parquet\",\"partitionValues\":{},\"dataChange\":true,\"size\":', {size:String},
        ',\"modificationTime\":0,\"stats\":', toJSONString({stats:String}), '}}')
    FORMAT LineAsString" > "$DIR/_delta_log/00000000000000000000.json"

# The single row of the data file first, so that the values the conditions below refer to are visible.
$CLICKHOUSE_LOCAL --session_timezone UTC --use_query_condition_cache 0 \
    --enable_delta_lake_native_metadata_reader 1 -q "SELECT * FROM deltaLakeLocal('$DIR');$queries"

rm -rf "$DIR"
