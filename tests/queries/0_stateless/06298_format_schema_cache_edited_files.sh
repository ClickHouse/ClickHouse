#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the Protobuf and CapnProto formats are not built in the fast test.

# The format schema cache keeps the parsed schemas, and parses a schema again when its file, or a file it imports,
# has changed. So an edited schema file takes effect on the next query without `SYSTEM CLEAR FORMAT SCHEMA CACHE`.
# Every edit below changes the size of the file, so that it is seen also within one tick of the file time.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

NAME="${CLICKHOUSE_TEST_UNIQUE_NAME}"
DATA="${NAME}.bin"

cleanup() {
    rm -f "${CLICKHOUSE_SCHEMA_FILES}/${NAME}"_*
    rm -f "${CLICKHOUSE_USER_FILES}/${NAME}"*.bin
}
trap cleanup EXIT

# The formats run on the server, so that the schemas are resolved in its `format_schema_path`.
write() {
    ${CLICKHOUSE_CLIENT} --query "
        INSERT INTO FUNCTION file('${DATA}', '$1', '$2')
        SETTINGS format_schema = '$3', engine_file_truncate_on_insert = 1
        VALUES $4"
    ${CLICKHOUSE_CLIENT} --query "SELECT hex(raw_blob) FROM file('${DATA}', 'RawBLOB')"
}

P_MAIN="${NAME}_main.proto"
P_DEP="${NAME}_dep.proto"
write_protobuf() { write Protobuf 'x UInt64, d Tuple(a UInt64)' "${P_MAIN}:M" "(1, tuple(2))"; }

printf 'syntax = "proto3";\nimport "%s";\nmessage M { uint64 x = 1; D d = 2; }\n' "${P_DEP}" > "${CLICKHOUSE_SCHEMA_FILES}/${P_MAIN}"
printf 'syntax = "proto3";\nmessage D { uint64 a = 1; }\n' > "${CLICKHOUSE_SCHEMA_FILES}/${P_DEP}"
echo "Protobuf"
write_protobuf
printf 'syntax = "proto3";\nimport "%s";\nmessage M { uint64 x = 3; D d = 2; }\n// edited\n' "${P_DEP}" > "${CLICKHOUSE_SCHEMA_FILES}/${P_MAIN}"
echo "Protobuf, the schema file is edited"
write_protobuf
printf 'syntax = "proto3";\nmessage D { uint64 a = 5; }\n// edited\n' > "${CLICKHOUSE_SCHEMA_FILES}/${P_DEP}"
echo "Protobuf, the imported file is edited"
write_protobuf

C_MAIN="${NAME}_main.capnp"
C_DEP="${NAME}_dep.capnp"
write_capnproto() { write CapnProto 'x UInt64, y UInt64, d Tuple(a UInt64, b UInt64)' "${C_MAIN}:M" "(1, 2, (3, 4))"; }

printf '@0xb5b6c3a7d4e5f617;\nusing D = import "%s";\nstruct M { x @0 :UInt64; y @1 :UInt64; d @2 :D.Inner; }\n' "${C_DEP}" > "${CLICKHOUSE_SCHEMA_FILES}/${C_MAIN}"
printf '@0xb5b6c3a7d4e5f618;\nstruct Inner { a @0 :UInt64; b @1 :UInt64; }\n' > "${CLICKHOUSE_SCHEMA_FILES}/${C_DEP}"
echo "CapnProto"
write_capnproto
printf '@0xb5b6c3a7d4e5f617;\nusing D = import "%s";\nstruct M { x @1 :UInt64; y @0 :UInt64; d @2 :D.Inner; }\n# edited\n' "${C_DEP}" > "${CLICKHOUSE_SCHEMA_FILES}/${C_MAIN}"
echo "CapnProto, the schema file is edited"
write_capnproto
printf '@0xb5b6c3a7d4e5f618;\nstruct Inner { a @1 :UInt64; b @0 :UInt64; }\n# edited\n' > "${CLICKHOUSE_SCHEMA_FILES}/${C_DEP}"
echo "CapnProto, the imported file is edited"
write_capnproto

# Formats which use one parsed CapnProto schema at once. Each of them creates the structs of the schema for itself.
P_SCHEMA="@0xb5b6c3a7d4e5f619; # ${NAME}
struct Inner { s @0 :Text; }
struct P { v @0 :UInt8; inner @1 :Inner; }"
for i in $(seq 1 8); do
    ${CLICKHOUSE_CLIENT} --query "
        INSERT INTO FUNCTION file('${NAME}_$i.bin', CapnProto, 'v UInt8, inner Tuple(s String)')
        SETTINGS format_schema_source = 'string', format_schema = '${P_SCHEMA}', format_schema_message_name = 'P',
                 engine_file_truncate_on_insert = 1
        VALUES ($i, tuple('a'))" && echo ok &
done | grep -c ok | xargs -I{} echo "parallel formats: {} of 8 succeeded"
wait
