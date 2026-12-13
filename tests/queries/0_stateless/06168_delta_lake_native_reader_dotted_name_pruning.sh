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

DIR="${CLICKHOUSE_TMP:?}/${CLICKHOUSE_TEST_UNIQUE_NAME:?}"
rm -rf "$DIR"
mkdir -p "$DIR/_delta_log"

$CLICKHOUSE_LOCAL -q "
INSERT INTO FUNCTION file('$DIR/data.parquet', Parquet, 'flat Int32, st Tuple(leaf Nullable(Int32))') VALUES (1, (100))"

SIZE=$(wc -c < "$DIR/data.parquet" | tr -d ' ')
FIELD_FLAT='{"name":"a.b","type":"integer","nullable":true,"metadata":{"delta.columnMapping.physicalName":"flat","delta.columnMapping.id":1}}'
FIELD_LEAF='{"name":"b","type":"integer","nullable":true,"metadata":{"delta.columnMapping.physicalName":"leaf","delta.columnMapping.id":3}}'
FIELD_STRUCT='{"name":"a","type":{"type":"struct","fields":['"$FIELD_LEAF"']},"nullable":true,"metadata":{"delta.columnMapping.physicalName":"st","delta.columnMapping.id":2}}'
SCHEMA='{"type":"struct","fields":['"$FIELD_FLAT"','"$FIELD_STRUCT"']}'
STATS='{"numRecords":1,"minValues":{"flat":1,"st":{"leaf":100}},"maxValues":{"flat":1,"st":{"leaf":100}},"nullCount":{"flat":0,"st":{"leaf":0}}}'

# The schema and the statistics are embedded in the actions as JSON strings.
$CLICKHOUSE_LOCAL --param_schema "$SCHEMA" --param_stats "$STATS" --param_size "$SIZE" -q "
SELECT '{\"protocol\":{\"minReaderVersion\":2,\"minWriterVersion\":5}}'
UNION ALL
SELECT concat('{\"metaData\":{\"id\":\"t\",\"format\":{\"provider\":\"parquet\",\"options\":{}},\"schemaString\":',
    toJSONString({schema:String}),
    ',\"partitionColumns\":[],\"configuration\":{\"delta.columnMapping.mode\":\"name\",\"delta.columnMapping.maxColumnId\":\"3\"}}}')
UNION ALL
SELECT concat('{\"add\":{\"path\":\"data.parquet\",\"partitionValues\":{},\"dataChange\":true,\"size\":', {size:String},
    ',\"modificationTime\":0,\"stats\":', toJSONString({stats:String}), '}}')
FORMAT LineAsString" > "$DIR/_delta_log/00000000000000000000.json"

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

rm -rf "$DIR"
