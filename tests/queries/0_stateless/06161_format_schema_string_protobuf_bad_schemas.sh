#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the Protobuf format is not built in the fast test.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# Invalid Protobuf schemas given with `format_schema_source` = 'string' give an exception. Imports cannot
# leave the schema directory.

function check()
{
    local schema="$1"
    ${CLICKHOUSE_CLIENT} --query "
        DESC format(Protobuf, '')
        SETTINGS format_schema_source = 'string', format_schema = \$\$${schema}\$\$, format_schema_message_name = 'M'
    " 2>&1 | grep -o -E '\([A-Z][A-Z_]+\)' | tail -n1
}

echo 'unterminated message'
check 'syntax = "proto3"; message M { int64 x = 1;'

echo 'recursive message'
check 'syntax = "proto3"; message M { M m = 1; int64 x = 2; }'

echo 'mutually recursive messages'
check 'syntax = "proto3"; message M { N n = 1; } message N { M m = 1; int32 y = 2; }'

echo 'import with a parent directory'
check 'syntax = "proto3"; import "../../../../../../etc/passwd"; message M { int64 x = 1; }'

echo 'import with an absolute path'
check 'syntax = "proto3"; import "/etc/passwd"; message M { int64 x = 1; }'

echo 'deeply nested messages'
check "syntax = \"proto3\"; $(printf 'message M { %.0s' $(seq 1 10000))$(printf '}%.0s' $(seq 1 10000))"

echo 'a valid schema'
${CLICKHOUSE_CLIENT} --query "
    DESC format(Protobuf, '')
    SETTINGS format_schema_source = 'string', format_schema = \$\$syntax = \"proto3\"; message M { M m = 1; int64 x = 2; }\$\$,
        format_schema_message_name = 'M', input_format_protobuf_skip_fields_with_unsupported_types_in_schema_inference = 1,
        print_pretty_type_names = 0
"
