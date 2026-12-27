#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The parts of the Cap'n Proto schema language around structs: imports, generic types, aliases, nested types,
# and the declarations that do not affect the encoding (constants, annotations, interfaces, default values).

SCHEMA_DIR="$(mktemp -d "${CLICKHOUSE_TMP}/capnproto_schemas_XXXXXX")"
SCHEMA_DIR="$(cd "${SCHEMA_DIR}" && pwd)"
trap 'rm -rf "${SCHEMA_DIR}"' EXIT
mkdir "${SCHEMA_DIR}/sub"

cat > "${SCHEMA_DIR}/types.capnp" <<'EOF'
# A file without an ID.
struct Pair(Key, Value) { key @0 :Key; value @1 :Value; }
enum Level { low @0; high @1; }
struct Outer { struct Inner { n @0 :UInt16; } inner @0 :Inner; }
EOF

cat > "${SCHEMA_DIR}/sub/extra.capnp" <<'EOF'
@0xa1b2c3d4e5f60718;
# The path of an import is relative to the directory of the file.
using Types = import "../types.capnp";
struct Extra { level @0 :Types.Level; names @1 :List(Text); }
EOF

cat > "${SCHEMA_DIR}/main.capnp" <<'EOF'
@0x844f048b15c12dab;

# There is no such file, but it is used only by an annotation, so it is not read.
using Cxx = import "/capnp/c++.capnp";
$Cxx.namespace("test::schema");

using Types = import "types.capnp";
using import "sub/extra.capnp".Extra;
# A path that starts with a slash is relative to the directory of the schemas.
using Absolute = import "/sub/extra.capnp";
using TextPair = Types.Pair(Text, Data);
using Numbers = List(Int32);

const answer :Int32 = 42;
const greeting :Text = "hello";
const inner :Types.Outer.Inner = (n = 5);
annotation note(struct, field, enumerant) :Text;

interface Service
{
    call @0 (request :Text, flags :List(Bool) = [true]) -> (response :Data);
}

struct Message $note("the message")
{
    id @0 :UInt64 = 7 $note("with a default value");
    pair @1 :TextPair;
    pairs @2 :List(Types.Pair(Text, Types.Outer.Inner));
    numbers @3 :Numbers;
    extra @4 :Extra;
    same @5 :Absolute.Extra;
    inner @6 :Types.Outer.Inner;
    level @7 :Types.Level = high;
    service @8 :Service;
    raw @9 :Data = 0x"ff 00";
    text @10 :Text = `a line of text
    ;
    unbound @11 :Types.Pair;
}
EOF

SKIP="input_format_capn_proto_skip_fields_with_unsupported_types_in_schema_inference = 1"

echo "structure"
${CLICKHOUSE_LOCAL} --query "DESC format(CapnProto, '') SETTINGS format_schema = '${SCHEMA_DIR}/main.capnp:Message', ${SKIP}"

echo "an alias of a generic type as a message"
${CLICKHOUSE_LOCAL} --query "DESC format(CapnProto, '') SETTINGS format_schema = '${SCHEMA_DIR}/main.capnp:TextPair'"

echo "a generic type without parameters as a message"
${CLICKHOUSE_LOCAL} --query "DESC format(CapnProto, '') SETTINGS format_schema = '${SCHEMA_DIR}/types.capnp:Pair'" 2>&1 | grep -o -F "Unsupported CapnProtoType: AnyPointer"

echo "data"
STRUCTURE="id UInt64, pair Tuple(key String, value String), pairs Array(Tuple(key String, value Tuple(n UInt16))), extra Tuple(level Enum8('low' = 0, 'high' = 1), names Array(String)), level Enum8('low' = 0, 'high' = 1)"
${CLICKHOUSE_LOCAL} --query "
    SELECT
        1::UInt64 AS id,
        ('k', 'v')::Tuple(key String, value String) AS pair,
        [('a', tuple(3)), ('b', tuple(4))]::Array(Tuple(key String, value Tuple(n UInt16))) AS pairs,
        ('high', ['x', 'y'])::Tuple(level Enum8('low' = 0, 'high' = 1), names Array(String)) AS extra,
        'low'::Enum8('low' = 0, 'high' = 1) AS level
    FORMAT CapnProto SETTINGS format_schema = '${SCHEMA_DIR}/main.capnp:Message'" \
    | ${CLICKHOUSE_LOCAL} --input-format CapnProto --structure "${STRUCTURE}" --format_schema "${SCHEMA_DIR}/main.capnp:Message" --query "SELECT * FROM table"

# An error has the file, the line and the reason.
check_error()
{
    echo "$1"
    printf '%s\n' "$2" > "${SCHEMA_DIR}/error.capnp"
    ${CLICKHOUSE_LOCAL} --query "DESC format(CapnProto, '') SETTINGS format_schema = '${SCHEMA_DIR}/error.capnp:Message'" 2>&1 \
        | sed -n -e 's/^Code: [0-9]*\. DB::Exception: //' -e 's/: The table structure cannot be extracted.*//p' | head -n1
}

echo "errors"
check_error "unknown type" 'struct Message {
  a @0 :Missing;
}'
check_error "unknown member" 'using Types = import "types.capnp";
struct Message { a @0 :Types.Missing; }'
check_error "missing import" 'struct Message { a @0 :import "missing.capnp".Missing; }'
check_error "import out of the directory" 'struct Message { a @0 :import "../outside.capnp".Missing; }'
check_error "alias cycle" 'using A = B;
using B = A;
struct Message { a @0 :A; }'
check_error "not a type" 'const number :Int32 = 1;
struct Message { a @0 :number; }'
check_error "not a pointer type as a parameter" 'using Types = import "types.capnp";
struct Message { a @0 :Types.Pair(Int32, Text); }'
check_error "too many parameters" 'using Types = import "types.capnp";
struct Message { a @0 :Types.Pair(Text, Text, Text); }'
check_error "duplicate number" 'struct Message { a @0 :Int32; b @0 :Int32; }'
check_error "skipped number" 'struct Message { a @0 :Int32; b @2 :Int32; }'
check_error "duplicate name" 'struct Message { a @0 :Int32; a @1 :Int32; }'
check_error "name of a field" 'struct Message { Field @0 :Int32; }'
check_error "union with one member" 'struct Message { u :union { a @0 :Int32; } }'
check_error "syntax" 'struct Message { a @0 :Int32 b @1 :Int32; }'
check_error "no message" 'struct Other { a @0 :Int32; }'
check_error "message is not a struct" 'enum Message { a @0; }'
