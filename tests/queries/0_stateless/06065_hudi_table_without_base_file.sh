#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: needs S3

# A Hudi table without a base file takes its columns from its latest commit that has a schema, with types that read the
# base files written later: a view created before the first base file reads it.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TABLE_PATH="06065_hudi_table_without_base_file/${CLICKHOUSE_TEST_UNIQUE_NAME}"

ID='{"name":"id","type":["null","long"],"default":null}'
NAME='{"name":"name","type":["null","string"],"default":null}'
TS='{"name":"ts","type":["null",{"type":"long","logicalType":"local-timestamp-micros"}],"default":null}'
POINT='{"name":"point","type":["null",{"type":"record","name":"point","fields":[{"name":"x","type":"int"}]}],"default":null}'
TAGS='{"name":"tags","type":["null",{"type":"array","items":["null","string"]}],"default":null}'

function schema()
{
    local IFS=','
    echo "{\"type\":\"record\",\"name\":\"t\",\"fields\":[$*]}"
}

# Writes stdin to a file of the table.
function put()
{
    ${CLICKHOUSE_CLIENT} -q "
        INSERT INTO FUNCTION s3(s3_conn, filename='${TABLE_PATH}/$1', format='RawBLOB', structure='content String')
        SETTINGS s3_truncate_on_insert = 1
        FORMAT RawBLOB"
}

# Writes a completed commit with a schema, as JSON in timeline layout 1 and as Avro in timeline layout 2.
function put_commit()
{
    ${CLICKHOUSE_CLIENT} --param_schema "$3" -q "
        INSERT INTO FUNCTION s3(s3_conn, filename='${TABLE_PATH}/$1', format='$2')
        SETTINGS s3_truncate_on_insert = 1
        SELECT map('schema', {schema:String}) AS extraMetadata"
}

function describe()
{
    ${CLICKHOUSE_CLIENT} -q "
        DESCRIBE hudi(s3_conn, filename='${TABLE_PATH}/$1/'$2)
        SETTINGS describe_compact_output = 1, print_pretty_type_names = 0"
}

# Writes a table without a base file that has the properties `$2` and no commit.
function created()
{
    printf 'hoodie.timeline.layout.version=1\nhoodie.populate.meta.fields=false\n%b' "$2" | put "$1/.hoodie/hoodie.properties"
}

echo "A table without a base file has the columns of its latest commit and no row"
printf 'hoodie.timeline.layout.version=1\nhoodie.table.create.schema=%s\n' "$(schema "$ID")" | put empty/.hoodie/hoodie.properties
put_commit empty/.hoodie/20260101000000000.commit JSONEachRow "$(schema "$ID" "$TS" "$POINT" "$TAGS")"
echo '{}' | put empty/.hoodie/20260102000000000.commit
describe empty
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM hudi(s3_conn, filename='${TABLE_PATH}/empty/')"

echo "A view created before the first base file reads this file"
${CLICKHOUSE_CLIENT} -q "
    CREATE VIEW hudi_view AS SELECT id, ts, point, tags FROM hudi(s3_conn, filename='${TABLE_PATH}/empty/');
    SELECT count() FROM hudi_view"
put_commit empty/.hoodie/20260103000000000.commit JSONEachRow "$(schema "$ID" "$TS" "$POINT" "$TAGS")"
${CLICKHOUSE_CLIENT} -q "
    INSERT INTO FUNCTION s3(s3_conn, filename='${TABLE_PATH}/empty/a_0-0-0_20260103000000000.parquet')
    SETTINGS s3_truncate_on_insert = 1
    SELECT * FROM values(
        'id Int64, ts Nullable(DateTime64(6, \'UTC\')), point Nullable(Tuple(x Int32)), tags Array(Nullable(String))',
        (1, '2020-01-02 03:04:05.123456', tuple(7), ['a', NULL]),
        (2, NULL, NULL, []))"
${CLICKHOUSE_CLIENT} -q "
    SELECT id, ts, point, point IS NULL, tags FROM hudi_view ORDER BY id;
    DROP VIEW hudi_view"

echo "A table of the Hudi engine uses the same format settings before and after its first base file"
# The engine reads with the format settings of the server and of its SETTINGS clause, not with the ones of the session. The
# base file has a local timestamp: its type and its time of day depend on `input_format_parquet_local_time_as_utc`.
LOCAL_TIMESTAMP_FILE="${CUR_DIR}/data_delta_lake/kernel_golden/data-reader-timestamp_ntz/delta/tsNtzPartition=2013-07-05 17%3A01%3A00.123456/part-00000-6240e68e-2304-449a-a1e6-0e24866d3508.c000.snappy.parquet"
LOCAL_TIMESTAMP='{"name":"tsNtz","type":["null",{"type":"long","logicalType":"local-timestamp-micros"}],"default":null}'
created engine "hoodie.table.create.schema=$(schema "$LOCAL_TIMESTAMP")\n"
${CLICKHOUSE_CLIENT} --input_format_parquet_local_time_as_utc 0 -q "
    CREATE TABLE hudi_engine_before ENGINE = Hudi(s3_conn, filename='${TABLE_PATH}/engine/')"
put_commit engine/.hoodie/20260101000000000.commit JSONEachRow "$(schema "$LOCAL_TIMESTAMP")"
put engine/a_0-0-0_20260101000000000.parquet < "$LOCAL_TIMESTAMP_FILE"
${CLICKHOUSE_CLIENT} --input_format_parquet_local_time_as_utc 0 -q "
    CREATE TABLE hudi_engine_after ENGINE = Hudi(s3_conn, filename='${TABLE_PATH}/engine/');
    SELECT table, type FROM system.columns
    WHERE database = currentDatabase() AND table IN ('hudi_engine_before', 'hudi_engine_after') AND name = 'tsNtz' ORDER BY table;
    SELECT tsNtz FROM hudi_engine_before SETTINGS session_timezone = 'Asia/Tokyo';
    SELECT tsNtz FROM hudi_engine_after SETTINGS session_timezone = 'Asia/Tokyo';
    DROP TABLE hudi_engine_before;
    DROP TABLE hudi_engine_after"

echo "A table that was never written has the columns of hoodie.table.create.schema"
created never_written "hoodie.table.create.schema=$(schema "$ID" "$NAME")\n"
describe never_written
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM hudi(s3_conn, filename='${TABLE_PATH}/never_written/')"

echo "The schema is the one of the latest completed commit that has one"
printf 'hoodie.timeline.layout.version=2\nhoodie.populate.meta.fields=false\n' | put commits/.hoodie/hoodie.properties
put_commit commits/.hoodie/timeline/20260101000000000_20260101000001000.commit Avro "$(schema "$ID")"
put_commit commits/.hoodie/timeline/20260102000000000_20260102000001000.commit Avro "$(schema "$ID" "$NAME")"
put_commit commits/.hoodie/timeline/20260103000000000_20260103000001000.commit Avro ''
put_commit commits/.hoodie/timeline/20260104000000000.commit.requested Avro "$(schema "$NAME")"
# Hudi reads an empty instant as a commit without metadata.
${CLICKHOUSE_CLIENT} -q "
    INSERT INTO FUNCTION s3(s3_conn, filename='${TABLE_PATH}/commits/.hoodie/timeline/20260105000000000_20260105000001000.commit', format='RawBLOB')
    SETTINGS s3_truncate_on_insert = 1
    SELECT ''"
describe commits

echo "The commits are ordered by their requested time as a string, as in Hudi"
# A requested time has 14 digits, to the second, or 17 digits, to the millisecond.
created mixed_times ""
put_commit mixed_times/.hoodie/20260101000000.commit JSONEachRow "$(schema "$ID" "$NAME")"
put_commit mixed_times/.hoodie/20250101000000000.commit JSONEachRow "$(schema "$ID")"
describe mixed_times

echo "A named type is defined once and can be referenced"
COLOR='{"name":"color","type":{"type":"enum","name":"color","symbols":["RED","GREEN"]}}'
DIGEST='{"name":"digest","type":{"type":"fixed","name":"md5","size":16}}'
PRICE='{"name":"price","type":{"type":"bytes","logicalType":"decimal","precision":20,"scale":3}}'
SAME_COLOR='{"name":"same_color","type":["null","color"]}'
created named_types "hoodie.table.create.schema=$(schema "$COLOR" "$DIGEST" "$PRICE" "$SAME_COLOR")\n"
describe named_types

echo "A reference is looked for in the enclosing namespace, then in the null namespace"
# A name alone is a reference even when it is `fixed`, the name that the Spark writer of Hudi 1.2.0 gives to the type of a
# decimal column. The Java library of Avro refers to a type of the null namespace by its name alone.
AMOUNT='{"name":"amount","type":{"type":"fixed","name":"fixed","size":5,"logicalType":"decimal","precision":10,"scale":2}}'
STATUS='{"name":"status","type":{"type":"enum","name":"status","namespace":"","symbols":["OPEN","PAID"]}}'
ORDER='{"type":"record","name":"order","namespace":"shop","fields":['"$AMOUNT"',{"name":"same_amount","type":"fixed"},'"$STATUS"',{"name":"same_status","type":"status"}]}'
created references "hoodie.table.create.schema=${ORDER}\n"
describe references

echo "A name is bound once, even when a type of the same name is defined later"
# `x` refers to the `foo` of the null namespace, as `shop.foo` is defined after it. The second use of `inner` has the same `x`.
FOO='{"name":"a","type":{"type":"fixed","name":"foo","namespace":"","size":4}}'
INNER='{"name":"b","type":{"type":"record","name":"inner","fields":[{"name":"x","type":"foo"},{"name":"y","type":{"type":"fixed","name":"foo","size":8}}]}}'
OUTER='{"type":"record","name":"outer","namespace":"shop","fields":['"$FOO"','"$INNER"',{"name":"c","type":"inner"}]}'
created bound_once "hoodie.table.create.schema=${OUTER}\n"
describe bound_once

echo "A union with null is the same type whether null is a name or an object"
created null_forms "hoodie.table.create.schema=$(schema '{"name":"as_name","type":["null","long"]}' '{"name":"as_object","type":[{"type":"null"},"long"]}')\n"
describe null_forms

echo "A field of type null has no column, as the Avro writer of Hudi does not write it"
# `null` alone is the primitive type, even when a type is named `null`.
created null_alone 'hoodie.table.create.schema={"type":"record","name":"t","namespace":"shop","fields":[{"name":"a","type":{"type":"fixed","name":"null","size":4}},{"name":"b","type":"null"},{"name":"c","type":{"type":"null"}}]}\n'
describe null_alone

echo "A record without a written field gives the meta fields of Hudi alone, and no column without them"
printf 'hoodie.timeline.layout.version=1\nhoodie.table.create.schema=%s\n' "$(schema '{"name":"ignored","type":"null"}')" | put only_null/.hoodie/hoodie.properties
describe only_null
created no_field "hoodie.table.create.schema=$(schema)\n"
describe no_field 2>&1 | grep -o "CANNOT_EXTRACT_TABLE_STRUCTURE" | head -1

echo "A union of one type without null is a group with this type as member0, as the Avro writer of Hudi writes it"
created union_of_one "hoodie.table.create.schema=$(schema '{"name":"one","type":["long"]}')\n"
describe union_of_one
${CLICKHOUSE_CLIENT} -q "CREATE TABLE hudi_engine_union ENGINE = Hudi(s3_conn, filename='${TABLE_PATH}/union_of_one/')"
echo '{}' | put union_of_one/.hoodie/20260101000000000.commit
${CLICKHOUSE_CLIENT} -q "
    INSERT INTO FUNCTION s3(s3_conn, filename='${TABLE_PATH}/union_of_one/a_0-0-0_20260101000000000.parquet')
    SETTINGS s3_truncate_on_insert = 1
    SELECT CAST(tuple(42), 'Tuple(member0 Nullable(Int64))') AS one"
${CLICKHOUSE_CLIENT} -q "
    SELECT one FROM hudi_engine_union;
    DROP TABLE hudi_engine_union"

echo "A uuid has the same value in a base file with UUID annotations and in one without them"
UUID_AS_FIXED='{"name":"as_fixed","type":{"type":"fixed","name":"uuid_bytes","size":16,"logicalType":"uuid"}}'
UUID_AS_STRING='{"name":"as_string","type":{"type":"string","logicalType":"uuid"}}'
created uuid "hoodie.table.create.schema=$(schema "$UUID_AS_FIXED" "$UUID_AS_STRING")\n"
describe uuid
${CLICKHOUSE_CLIENT} -q "CREATE TABLE hudi_engine_uuid ENGINE = Hudi(s3_conn, filename='${TABLE_PATH}/uuid/')"
echo '{}' | put uuid/.hoodie/20260101000000000.commit
${CLICKHOUSE_CLIENT} -q "
    INSERT INTO FUNCTION s3(s3_conn, filename='${TABLE_PATH}/uuid/annotated_0-0-0_20260101000000000.parquet')
    SETTINGS s3_truncate_on_insert = 1
    SELECT toUUID('12345678-1234-5678-9abc-123456789abc') AS as_fixed, toUUID('12345678-1234-5678-9abc-123456789abc') AS as_string"
${CLICKHOUSE_CLIENT} -q "
    INSERT INTO FUNCTION s3(s3_conn, filename='${TABLE_PATH}/uuid/plain_0-0-0_20260101000000000.parquet')
    SETTINGS s3_truncate_on_insert = 1
    SELECT toFixedString(unhex('12345678123456789abc123456789abc'), 16) AS as_fixed, '12345678-1234-5678-9abc-123456789abc' AS as_string"
${CLICKHOUSE_CLIENT} -q "
    SELECT count() FROM hudi_engine_uuid
    WHERE as_fixed = toUUID('12345678-1234-5678-9abc-123456789abc') AND as_string = '12345678-1234-5678-9abc-123456789abc';
    DROP TABLE hudi_engine_uuid"

echo "A schema that cannot be written to a Parquet file is refused"
created union "hoodie.table.create.schema=$(schema '{"name":"either","type":["int","string"]}')\n"
describe union 2>&1 | grep -o "NOT_IMPLEMENTED" | head -1
created recursive 'hoodie.table.create.schema={"type":"record","name":"node","fields":[{"name":"next","type":["null","node"]}]}\n'
describe recursive 2>&1 | grep -o "NOT_IMPLEMENTED" | head -1
created nanos "hoodie.table.create.schema=$(schema '{"name":"at","type":{"type":"long","logicalType":"timestamp-nanos"}}')\n"
describe nanos 2>&1 | grep -o "NOT_IMPLEMENTED" | head -1
created null_items 'hoodie.table.create.schema={"type":"record","name":"t","namespace":"shop","fields":[{"name":"a","type":{"type":"fixed","name":"null","size":4}},{"name":"c","type":{"type":"array","items":"null"}}]}\n'
describe null_items 2>&1 | grep -o "NOT_IMPLEMENTED" | head -1
created malformed 'hoodie.table.create.schema=not a schema\n'
describe malformed 2>&1 | grep -o "INCORRECT_DATA" | head -1

echo "A schema of more than 100000 elements is refused, whether a reference or a field passes this limit"
# Each record refers twice to the record before it, so these 15 records give 98287 elements of a Parquet schema. A
# reference to `R10` then copies 3071 elements. 1713 fields reach the limit and one more passes it.
CHAIN='{"name":"f0","type":{"type":"record","name":"R0","fields":[{"name":"v","type":"long"}]}}'
for i in $(seq 1 14)
do
    CHAIN="${CHAIN},{\"name\":\"f${i}\",\"type\":{\"type\":\"record\",\"name\":\"R${i}\",\"fields\":[{\"name\":\"a\",\"type\":\"R$((i - 1))\"},{\"name\":\"b\",\"type\":\"R$((i - 1))\"}]}}"
done
created limit_at_a_reference "hoodie.table.create.schema=$(schema "$CHAIN" '{"name":"last","type":"R10"}')\n"
describe limit_at_a_reference 2>&1 | grep -o "limit_at_a_reference/ has more than 100000 elements" | head -1
FIELDS=$(printf '{"name":"c%d","type":"int"},' $(seq 1 1714))
created limit_at_a_field "hoodie.table.create.schema=$(schema "$CHAIN" "${FIELDS%,}")\n"
describe limit_at_a_field 2>&1 | grep -o "limit_at_a_field/ has more than 100000 elements" | head -1

echo "A schema that keeps more than 10000000 bytes of names is refused, whether a reference or a named type passes this limit"
# The field of `R0` has a name of 262144 bytes, and each reference to `R0` copies this name. With the definition of `R0`,
# 37 references keep 38 copies of it, 9961472 bytes, and one more reference passes the limit.
LONG_NAME=$(printf 'v%.0s' $(seq 1 262144))
REFERENCES=$(printf '{"name":"c%d","type":"R0"},' $(seq 1 38))
LONG_RECORD="{\"name\":\"f0\",\"type\":{\"type\":\"record\",\"name\":\"R0\",\"fields\":[{\"name\":\"${LONG_NAME}\",\"type\":\"long\"}]}}"
created limit_at_a_name "hoodie.table.create.schema=$(schema "$LONG_RECORD" "${REFERENCES%,}")\n"
describe limit_at_a_name 2>&1 | grep -o "limit_at_a_name/ has more than 10000000 bytes of names" | head -1
# The record has a namespace of 262144 bytes, and the full name of each enum starts with it. The record and 37 enums keep
# 38 copies of it, and one more enum passes the limit.
ENUMS=''
for i in $(seq 1 38)
do
    ENUMS="${ENUMS},{\"name\":\"c${i}\",\"type\":{\"type\":\"enum\",\"name\":\"e${i}\",\"symbols\":[\"A\"]}}"
done
created limit_at_a_full_name "hoodie.table.create.schema={\"type\":\"record\",\"name\":\"t\",\"namespace\":\"${LONG_NAME}\",\"fields\":[${ENUMS#,}]}\n"
describe limit_at_a_full_name 2>&1 | grep -o "limit_at_a_full_name/ has more than 10000000 bytes of names" | head -1

echo "A reference does not keep the name of the field that defines its type"
# The field that defines `F` has the name of 262144 bytes. A copy of this name for each of the 600 references would take
# 157286400 bytes.
REFERENCES=$(printf '{"name":"c%d","type":"F"},' $(seq 1 600))
LONG_DEFINITION="{\"name\":\"${LONG_NAME}\",\"type\":{\"type\":\"fixed\",\"name\":\"F\",\"size\":1}}"
created name_of_a_definition "hoodie.table.create.schema=$(schema "$LONG_DEFINITION" "${REFERENCES%,}")\n"
QUERY_ID="${CLICKHOUSE_TEST_UNIQUE_NAME}_name_of_a_definition"
${CLICKHOUSE_CLIENT} --query_id "$QUERY_ID" -q "DESCRIBE hudi(s3_conn, filename='${TABLE_PATH}/name_of_a_definition/') FORMAT Null"
${CLICKHOUSE_CLIENT} -q "SYSTEM FLUSH LOGS query_log"
${CLICKHOUSE_CLIENT} -q "
    SELECT memory_usage < 67108864 FROM system.query_log
    WHERE current_database = currentDatabase() AND query_id = '${QUERY_ID}' AND type = 'QueryFinish'"

echo "Only a table of Parquet base files read as Parquet takes its columns from a commit"
# Hudi reads the base file format from `hoodie.table.base.file.format`, then from its former name, and Parquet is the default.
for key in hoodie.table.base.file.format hoodie.table.ro.file.format
do
    created "$key" "$key=ORC\nhoodie.table.create.schema=$(schema "$ID")\n"
    describe "$key" 2>&1 | grep -o "CANNOT_EXTRACT_TABLE_STRUCTURE" | head -1
    describe "$key" ", format='ORC'" 2>&1 | grep -o "CANNOT_EXTRACT_TABLE_STRUCTURE" | head -1
done
describe never_written ", format='ORC'" 2>&1 | grep -o "CANNOT_EXTRACT_TABLE_STRUCTURE" | head -1

echo "The partition columns that a commit leaves out are added as strings, with a hive-style partitioning"
# Hudi adds them with `hoodie.datasource.write.drop.partition.columns`, in the order of `hoodie.table.partition.fields`, and
# without the partition type that a custom key generator writes after a name. Once the table has base files, such a column
# is read from the names of their directories, which only a hive-style partitioning gives.
DROPPED='hoodie.datasource.write.drop.partition.columns=true\nhoodie.datasource.write.hive_style_partitioning=true\n'
created dropped "${DROPPED}hoodie.table.partition.fields=region:SIMPLE,day\nhoodie.table.create.schema=$(schema "$ID")\n"
describe dropped
created not_hive_style "hoodie.datasource.write.drop.partition.columns=true\nhoodie.table.partition.fields=region\nhoodie.table.create.schema=$(schema "$ID")\n"
describe not_hive_style
created not_dropped "hoodie.datasource.write.hive_style_partitioning=true\nhoodie.table.partition.fields=region\nhoodie.table.create.schema=$(schema "$ID")\n"
describe not_dropped
# Hudi keeps the partition columns that a commit has, and throws when it has only some of them.
created partial "${DROPPED}hoodie.table.partition.fields=id,region\nhoodie.table.create.schema=$(schema "$ID")\n"
describe partial 2>&1 | grep -o "INCORRECT_DATA" | head -1
