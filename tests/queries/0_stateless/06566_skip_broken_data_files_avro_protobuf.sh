#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: `Avro` and `Protobuf` are not available there.
# `engine_file_skip_failed_data_files` skips files with broken contents in the formats that report them with codes of
# their own: `Avro` (also when it is split into segments by parallel parsing), `Protobuf`, `RowBinaryWithNames`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DATA_DIR=${CLICKHOUSE_USER_FILES_UNIQUE:?}

cleanup() {
    rm -rf "$DATA_DIR"
}
trap cleanup EXIT

mkdir -p "$DATA_DIR"

for format in Avro Protobuf RowBinaryWithNames; do
    for i in 1 2; do
        $CLICKHOUSE_LOCAL -q "SELECT $i::UInt32 AS a FORMAT $format" > "$DATA_DIR/good$i.$format"
    done
done

# A part of the magic bytes, a part of the metadata, not an `Avro` file.
printf 'Obj' > "$DATA_DIR/magic.Avro"
head -c 30 "$DATA_DIR/good1.Avro" > "$DATA_DIR/metadata.Avro"
echo 'this is not an Avro file' > "$DATA_DIR/garbage.Avro"
# A message of 2 bytes: the field 1 with the invalid wire type 7.
printf '\x02\x0f\x01' > "$DATA_DIR/message.Protobuf"
# One column with the corrupted name `X`, of 4 bytes.
printf '\x01\x01X\x01\x00\x00\x00' > "$DATA_DIR/name.RowBinaryWithNames"

for file in magic.Avro metadata.Avro garbage.Avro message.Protobuf name.RowBinaryWithNames; do
    format=${file#*.}
    for max_parsing_threads in 4 1; do
        echo "$file, max_parsing_threads = $max_parsing_threads"
        QUERY="SELECT sum(a) FROM file(['$DATA_DIR/good1.$format', '$DATA_DIR/$file', '$DATA_DIR/good2.$format'], $format, 'a UInt32')
            SETTINGS max_threads = 1, input_format_parallel_parsing = 1, max_parsing_threads = $max_parsing_threads, input_format_skip_unknown_fields = 1"
        $CLICKHOUSE_CLIENT -q "$QUERY, engine_file_skip_failed_data_files = 0" 2>&1 \
            | grep -o -m1 -E 'AVRO_EXCEPTION|UNKNOWN_PROTOBUF_FORMAT|CANNOT_SKIP_UNKNOWN_FIELD'
        # Every skipped file is logged with a warning, so silence server logs.
        $CLICKHOUSE_CLIENT --send_logs_level=fatal -q "$QUERY, engine_file_skip_failed_data_files = 1" 2>&1
    done
done

# An unavailable schema registry is not an error of the file.
echo 'schema registry'
printf '\x00\x00\x00\x00\x01\x02' > "$DATA_DIR/confluent.avro"
$CLICKHOUSE_CLIENT --send_logs_level=fatal -q "
    SELECT sum(a) FROM file('$DATA_DIR/confluent.avro', AvroConfluent, 'a UInt32')
    SETTINGS engine_file_skip_failed_data_files = 1, format_avro_schema_registry_url = 'http://localhost:1', format_avro_schema_registry_max_retries = 0" 2>&1 \
    | grep -o -m1 'NETWORK_ERROR'
