#!/usr/bin/env bash
# Tags: no-fasttest

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `clickhouse-local` caches the schemas given with `format_schema_source` under its working directory.
WORKDIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
mkdir -p "$WORKDIR"
cd "$WORKDIR" || exit 1

# A chain of distinct messages, each having a field of the type of the next one, is not limited
# by the protobuf library, but was processed recursively both by the schema inference and while
# building the serializer, so a long chain used to exhaust the thread stack.

# Prints a schema with the messages `M0`, ..., `M<depth>`, where `M<i>` has the field `f` of the type `M<i+1>`,
# and the last one has the field `x` of the type `uint32`.
make_schema() {
    python3 -c "
depth = $1
print('syntax = \"proto3\"; ' + ' '.join('message M{}{{M{} f=1;}}'.format(i, i + 1) for i in range(depth)) + ' message M{}{{uint32 x=1;}}'.format(depth))
"
}

# Prints the name of a column matching the field `x` of the last message, like `f.f.f.x`.
make_column_name() {
    python3 -c "print('f.' * $1 + 'x')"
}

check_too_deep() {
    local output
    output=$(cat)
    if grep -q -F 'TOO_DEEP_RECURSION' <<< "$output"
    then
        echo "OK"
    else
        echo "FAIL: $(head -c 1000 <<< "$output" | tr '\n' ' ')"
    fi
}

run_desc() {
    ${CLICKHOUSE_LOCAL} --query "
    DESC format(Protobuf, '')
    SETTINGS format_schema_source = 'string', format_schema = '$(make_schema "$1")', format_schema_message_name = 'M0'
    "
}

run_write() {
    ${CLICKHOUSE_LOCAL} --query "
    SELECT toUInt32(1) AS \`$(make_column_name "$1")\`
    FORMAT Protobuf
    SETTINGS format_schema_source = 'string', format_schema = '$(make_schema "$1")', format_schema_message_name = 'M0'
    "
}

DEPTH=2000

# Schema inference.
run_desc 3
run_desc $DEPTH 2>&1 | check_too_deep

# Building the serializer for a column nested as deep as the chain.
run_write 3 | od -An -tx1 -v | tr -d ' \n'
echo
run_write $DEPTH 2>&1 | check_too_deep

# Unsupported fields skipped during schema inference must not count as nesting levels:
# a shallow message with many skipped fields of an empty message type.
SHALLOW_SCHEMA=$(python3 -c "
print('syntax = \"proto3\"; message E {} message Inner {' + ' '.join('E e{}={};'.format(i, i + 1) for i in range(1500)) + ' uint32 x=1501;} message Root {Inner m=1;}')
")
${CLICKHOUSE_LOCAL} --query "
DESC format(Protobuf, '')
SETTINGS format_schema_source = 'string', format_schema = '$SHALLOW_SCHEMA', format_schema_message_name = 'Root',
    input_format_protobuf_skip_fields_with_unsupported_types_in_schema_inference = 1
"

# A chain of schema files, each importing the next one, is loaded by the protobuf library recursively,
# so a long chain used to exhaust the thread stack. It must be rejected, and the process must keep working.
# A small stack makes a short chain enough.
SCHEMA_DIR="$PWD/imports"
mkdir "$SCHEMA_DIR"
IMPORT_DEPTH=5000
python3 - "${SCHEMA_DIR}" "${IMPORT_DEPTH}" <<'PY'
import sys
schema_dir, depth = sys.argv[1], int(sys.argv[2])
for i in range(depth + 1):
    with open(f'{schema_dir}/deep_{i}.proto', 'w') as f:
        f.write('syntax = "proto3";\n' + (f'import "deep_{i - 1}.proto";\n' if i else '') + f'message D{i} {{ int64 x = 1; }}\n')
with open(f'{schema_dir}/shallow_0.proto', 'w') as f:
    f.write('syntax = "proto3";\nmessage S0 { int64 x = 1; }\n')
for i in (1, 2):
    with open(f'{schema_dir}/shallow_{i}.proto', 'w') as f:
        f.write(f'syntax = "proto3";\nimport "shallow_{i - 1}.proto";\nmessage S{i} {{ S{i - 1} f = 1; }}\n')
PY

# Twice in one process (the second query reuses the cached importer), then a query that must still work.
OUTPUT=$(ulimit -s 1024; ${CLICKHOUSE_LOCAL} --ignore-error --query "
DESC format(Protobuf, '') SETTINGS format_schema = '${SCHEMA_DIR}/deep_${IMPORT_DEPTH}.proto:D${IMPORT_DEPTH}';
DESC format(Protobuf, '') SETTINGS format_schema = '${SCHEMA_DIR}/deep_${IMPORT_DEPTH}.proto:D${IMPORT_DEPTH}';
SELECT 'alive';
" 2>&1)
COUNTS="$(grep -c -F 'TOO_DEEP_RECURSION' <<< "$OUTPUT") $(grep -c -x 'alive' <<< "$OUTPUT")"
if [ "$COUNTS" = "2 1" ]
then
    echo "$COUNTS"
else
    echo "FAIL: $(head -c 1000 <<< "$OUTPUT" | tr '\n' ' ')"
fi

# A short chain of imports is a valid schema, and its imported types resolve.
${CLICKHOUSE_LOCAL} --query "DESC format(Protobuf, '') SETTINGS format_schema = '${SCHEMA_DIR}/shallow_2.proto:S2'"

rm -rf "$WORKDIR"
