#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: needs CapnProto

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# The fields of the schema are matched to the columns by name.
URL="${CLICKHOUSE_URL}&format_schema_source=string&format_schema_message_name=M"
SCHEMA='@0x801f030c2b67bf19; struct M { x @0 :UInt64; }'

${CLICKHOUSE_CURL} -sS -G "$URL" --data-urlencode "format_schema=$SCHEMA" \
    --data-urlencode "query=SELECT 1::UInt64 AS x, 2::UInt32 AS x FORMAT CapnProto" | grep -a -o -m1 'AMBIGUOUS_COLUMN_NAME'
${CLICKHOUSE_CURL} -sS -G "$URL" --data-urlencode "format_schema=$SCHEMA" \
    --data-urlencode "query=SELECT 1::UInt64 AS x FORMAT CapnProto" | wc -c
