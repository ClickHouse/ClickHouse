#!/usr/bin/env bash
# Tags: no-parallel
# Tag no-parallel: dumps every database of the server.
# `clickhouse-client --dump-schema` without a list dumps every database except the excluded ones.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./04836_client_dump_schema.lib
. "$CUR_DIR"/04836_client_dump_schema.lib
exec < /dev/null

run "
CREATE DATABASE ${D}_a;
CREATE TABLE ${D}_a.t (x UInt8) ENGINE = Memory;
CREATE DATABASE ${D}_b;
"
$CLICKHOUSE_CLIENT --dump-schema --dump-schema-exclude="default,${D}_b" > "$WORK/all.sql" 2>/dev/null
echo "rc=$?"
heads "$WORK/all.sql" | grep -E ' d_(a|b)(\.|$)'
echo "default: $(grep -cE '^CREATE DATABASE (IF NOT EXISTS )?default$' "$WORK/all.sql")"

drop "${D}_a" "${D}_b"
rm -rf "$WORK"
