#!/usr/bin/env bash

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# Schema inference for a CapnProto struct that contains itself, given with `format_schema_source` = 'string',
# reports the struct instead of recursing until the stack is exhausted.

function check()
{
    local schema="$1"
    ${CLICKHOUSE_CLIENT} --query "
        DESC format(CapnProto, '')
        SETTINGS format_schema_source = 'string', format_schema = \$\$${schema}\$\$, format_schema_message_name = 'M'
    " 2>&1 | grep -o -E '\([A-Z][A-Z_]+\)' | tail -n1
}

echo 'recursive struct'
check '@0x844f048b15c12dab; struct M { m @0 :M; x @1 :Int64; }'

echo 'recursive struct in a list'
check '@0x844f048b15c12dab; struct M { l @0 :List(N); } struct N { m @0 :M; y @1 :Int32; }'

echo 'recursive struct below the message'
check '@0x844f048b15c12dab; struct M { n @0 :N; } struct N { n @0 :N; y @1 :Int32; }'

echo 'recursive struct with unsupported fields skipped'
${CLICKHOUSE_CLIENT} --query "
    DESC format(CapnProto, '')
    SETTINGS format_schema_source = 'string', format_schema = \$\$@0x844f048b15c12dab; struct M { m @0 :M; l @1 :List(M); x @2 :Int64; }\$\$,
        format_schema_message_name = 'M', input_format_capn_proto_skip_fields_with_unsupported_types_in_schema_inference = 1,
        print_pretty_type_names = 0
"
