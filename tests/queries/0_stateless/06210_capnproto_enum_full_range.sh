#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `clickhouse-local` caches schemas under its working directory.
WORKDIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
mkdir -p "$WORKDIR"
cd "$WORKDIR" || exit 1
# `format_schema` below needs an absolute path, and `CLICKHOUSE_TMP` may be relative.
WORKDIR=$PWD

# The enum E of the schema has the enumerants v0 .. v<N - 1>, so its values are 0 .. N - 1.
# A schema of 32768 enumerants is too long for a query, so every schema is a file.
write_schema()
{
    {
        echo '@0x844f048b15c12dab;'
        echo 'enum E {'
        seq 0 $(($1 - 1)) | awk '{ printf "v%d @%d;\n", $1, $1 }'
        echo '}'
        echo 'struct T { e @0 :E; }'
    } > "$WORKDIR/e$1.capnp"
}

# The elements 'v0' = 0 .. 'v<N - 1>' = N - 1 of a ClickHouse Enum.
elements()
{
    seq 0 $(($1 - 1)) | awk '{ printf "%s'\''v%d'\'' = %d", (NR > 1 ? ", " : ""), $1, $1 }'
}

# A message of T with e = $1.
message()
{
    printf '00000000020000000000000001000000%02x%02x000000000000' $(($1 & 255)) $(($1 >> 8))
}

query()
{
    ${CLICKHOUSE_LOCAL} --query "$1 SETTINGS format_schema = '$WORKDIR/e$2.capnp:T', format_capn_proto_enum_comparising_mode = 'by_values'"
}

error_code()
{
    query "$1" "$2" 2>&1 | grep -o -E 'CAPN_PROTO_BAD_[A-Z]+' | head -n1
}

for n in 128 129 32768 32769; do write_schema "$n"; done

# 128 enumerants fit Enum8.
query "SELECT e FROM format(CapnProto, \$\$e Enum8($(elements 128))\$\$, unhex('$(message 127)'))" 128
# 129 enumerants do not, even if the Enum8 has an element for every number of the schema modulo 256.
error_code "SELECT e FROM format(CapnProto, \$\$e Enum8('m' = -128, $(elements 128))\$\$, unhex('$(message 128)'))" 129

# Schema inference: up to 128 enumerants are Enum8, up to 32768 are Enum16.
for n in 128 129 32768; do
    query "SELECT e, splitByChar('(', toTypeName(e))[1] FROM format(CapnProto, unhex('$(message $((n - 1)))'))" "$n"
done
error_code "SELECT e FROM format(CapnProto, unhex('$(message 0)'))" 32769
