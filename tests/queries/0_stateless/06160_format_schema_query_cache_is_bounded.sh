#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the Protobuf and CapnProto formats are not built in the fast test.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# The result of every distinct schema query of `format_schema_source` = 'query' is stored in its own file in the
# `__cache__` directory, and the number of these files is bounded by `format_schema_cache_max_entries`.

WORKDIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "$WORKDIR"
mkdir -p "$WORKDIR/__cache__"

# Files left by a previous run count as well, the oldest are deleted first. A temporary file is not a cached schema.
for i in 1 2 3 4 5 6 7 8; do
    echo 'syntax = "proto3"; message Old { int64 x = 1; }' > "$WORKDIR/__cache__/old$i.proto"
    touch -d "2020-01-0$i" "$WORKDIR/__cache__/old$i.proto"
done
echo 'leftover' > "$WORKDIR/__cache__/leftover.proto.tmp"

QUERIES=""
for i in $(seq 1 20); do
    QUERIES+="SELECT $i AS x FORMAT Protobuf SETTINGS format_schema_source = 'query', format_schema = 'SELECT ''syntax = \"proto3\"; message M$i { int64 x = 1; }''', format_schema_message_name = 'M$i';"
    QUERIES+="SELECT $i AS x FORMAT CapnProto SETTINGS format_schema_source = 'query', format_schema = 'SELECT ''@0x844f048b15c12dab; struct M$i { x @0 :Int64; }''', format_schema_message_name = 'M$i';"
done
# The first results were deleted, and are stored again.
QUERIES+="SELECT 1 AS x FORMAT Protobuf SETTINGS format_schema_source = 'query', format_schema = 'SELECT ''syntax = \"proto3\"; message M1 { int64 x = 1; }''', format_schema_message_name = 'M1';"
QUERIES+="SELECT 1 AS x FORMAT CapnProto SETTINGS format_schema_source = 'query', format_schema = 'SELECT ''@0x844f048b15c12dab; struct M1 { x @0 :Int64; }''', format_schema_message_name = 'M1';"

# The cache directory of clickhouse-local is relative to the working directory.
(cd "$WORKDIR" && ${CLICKHOUSE_LOCAL} --logger.console=0 --multiquery "$QUERIES" -- --format_schema_cache_max_entries=5 > output.bin)

echo "output bytes: $(wc -c < "$WORKDIR/output.bin")"
echo "cached schemas: $(find "$WORKDIR/__cache__" -type f ! -name '*.tmp' | wc -l)"
echo "old schemas: $(find "$WORKDIR/__cache__" -type f -name 'old*' | wc -l)"
echo "temporary files: $(find "$WORKDIR/__cache__" -type f -name '*.tmp' | wc -l)"

# Without a limit nothing is deleted.
(cd "$WORKDIR" && ${CLICKHOUSE_LOCAL} --logger.console=0 --multiquery "$QUERIES" -- --format_schema_cache_max_entries=0 > /dev/null)
echo "cached schemas without a limit: $(find "$WORKDIR/__cache__" -type f ! -name '*.tmp' | wc -l)"

rm -rf "$WORKDIR"
