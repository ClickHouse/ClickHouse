#!/usr/bin/env bash
# Tags: no-fasttest, no-msan
# no-fasttest: the Delta Lake kernel (Rust) is not built in the fast test
# no-msan: the Delta Lake kernel (Rust) is not built with MSan

# A Delta Lake table with column mapping can have a top-level field `a.b` next to a struct `a` with a field `b`, so both
# have the same name of the subcolumn. File pruning of the native reader of the transaction log must not apply
# a condition on `a.b` to the statistics of the other column, which would skip the file with the matching row.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The arguments: the directory, the structure and the values of the data file, the Delta Lake type of `a.b`,
# and the minimum and the maximum values in the statistics.
make_table()
{
    local dir=$1 structure=$2 values=$3 flat_type=$4 min_max=$5
    rm -rf "$dir"
    mkdir -p "$dir/_delta_log"

    $CLICKHOUSE_LOCAL -q "INSERT INTO FUNCTION file('$dir/data.parquet', Parquet, '$structure') VALUES $values"

    local size field_flat field_leaf field_struct schema stats
    size=$(wc -c < "$dir/data.parquet" | tr -d ' ')
    field_flat='{"name":"a.b","type":'"$flat_type"',"nullable":true,"metadata":{"delta.columnMapping.physicalName":"flat","delta.columnMapping.id":1}}'
    field_leaf='{"name":"b","type":"integer","nullable":true,"metadata":{"delta.columnMapping.physicalName":"leaf","delta.columnMapping.id":3}}'
    field_struct='{"name":"a","type":{"type":"struct","fields":['"$field_leaf"']},"nullable":true,"metadata":{"delta.columnMapping.physicalName":"st","delta.columnMapping.id":2}}'
    schema='{"type":"struct","fields":['"$field_flat"','"$field_struct"']}'
    stats='{"numRecords":1,"minValues":'"$min_max"',"maxValues":'"$min_max"',"nullCount":{"flat":0,"st":{"leaf":0}}}'

    # The schema and the statistics are embedded in the actions as JSON strings.
    $CLICKHOUSE_LOCAL --param_schema "$schema" --param_stats "$stats" --param_size "$size" -q "
    SELECT '{\"protocol\":{\"minReaderVersion\":2,\"minWriterVersion\":5}}'
    UNION ALL
    SELECT concat('{\"metaData\":{\"id\":\"t\",\"format\":{\"provider\":\"parquet\",\"options\":{}},\"schemaString\":',
        toJSONString({schema:String}),
        ',\"partitionColumns\":[],\"configuration\":{\"delta.columnMapping.mode\":\"name\",\"delta.columnMapping.maxColumnId\":\"3\"}}}')
    UNION ALL
    SELECT concat('{\"add\":{\"path\":\"data.parquet\",\"partitionValues\":{},\"dataChange\":true,\"size\":', {size:String},
        ',\"modificationTime\":0,\"stats\":', toJSONString({stats:String}), '}}')
    FORMAT LineAsString" > "$dir/_delta_log/00000000000000000000.json"
}

DIR="${CLICKHOUSE_TMP:?}/${CLICKHOUSE_TEST_UNIQUE_NAME:?}"

make_table "$DIR" 'flat Int32, st Tuple(leaf Nullable(Int32))' '(1, (100))' '"integer"' '{"flat":1,"st":{"leaf":100}}'

for pruning in 1 0
do
    $CLICKHOUSE_LOCAL --allow_experimental_delta_lake_native_metadata_reader 1 --delta_lake_enable_engine_predicate $pruning -q "
        SELECT $pruning, count() FROM deltaLakeLocal('$DIR') WHERE \`a.b\` = 1;
        SELECT $pruning, count() FROM deltaLakeLocal('$DIR') WHERE \`a.b\` = 2;
        SELECT $pruning, count() FROM deltaLakeLocal('$DIR') WHERE a.b = 1;
        SELECT $pruning, count() FROM deltaLakeLocal('$DIR') WHERE tupleElement(a, 'b') = 100;
        SELECT $pruning, count() FROM deltaLakeLocal('$DIR') WHERE tupleElement(a, 'b') = 1;
        SELECT $pruning, \`a.b\`, a FROM deltaLakeLocal('$DIR');"
done

# The top-level `a.b` is an array, which has no statistics, but the condition on it must not be applied to the statistics
# of the field of the struct either.
make_table "$DIR" 'flat Array(Nullable(Int32)), st Tuple(leaf Nullable(Int32))' '([1], (100))' \
    '{"type":"array","elementType":"integer","containsNull":true}' '{"st":{"leaf":100}}'

for pruning in 1 0
do
    $CLICKHOUSE_LOCAL --allow_experimental_delta_lake_native_metadata_reader 1 --delta_lake_enable_engine_predicate $pruning -q "
        SELECT 'array', $pruning, count() FROM deltaLakeLocal('$DIR') WHERE toString(\`a.b\`) = '[1]';
        SELECT 'array', $pruning, count() FROM deltaLakeLocal('$DIR') WHERE CAST(\`a.b\` AS String) = '[1]';
        SELECT 'array', $pruning, count() FROM deltaLakeLocal('$DIR') WHERE length(\`a.b\`) = 1;
        SELECT 'array', $pruning, count() FROM deltaLakeLocal('$DIR') WHERE tupleElement(a, 'b') = 100;
        SELECT 'array', $pruning, count() FROM deltaLakeLocal('$DIR') WHERE tupleElement(a, 'b') = 1;"
done

rm -rf "$DIR"
